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
/// #14431: the PostgreSQL Deadlocks alert counts the deadlock counter when the server log gives no report.
/// Each test drives the worker's own check over a store. Time passes by moving the stored rows back.
/// </summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
[Collection("live-postgres")]
public sealed class PgDeadlockAlertWithoutLogLiveTests
{
    private const string ServerName = "pg-deadlocks-without-log";
    private const string Reason = "logging_collector is off on this target";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly string Key = ServerId.ToString(CultureInfo.InvariantCulture);

    [Fact]
    public Task ACounterRise_IsSentOnce_AndClearsAfterTheHour() => RunAsync(async life =>
    {
        await life.LogRunAsync("pg_deadlocks", 1, "PERMISSIONS", Reason);
        await life.SampleAsync(12, ("appdb", 7), ("otherdb", 3));
        await life.SampleAsync(6, ("appdb", 9), ("otherdb", 4));
        await life.PassAsync();
        await life.PassAsync();

        Assert.Equal(1, await life.FiresAsync());
        var post = Assert.Single(life.Posts);
        Assert.Contains("appdb: 2", post, StringComparison.Ordinal);
        Assert.Contains("otherdb: 1", post, StringComparison.Ordinal);
        Assert.Contains(Reason, post, StringComparison.Ordinal);

        /* A service that starts while the alert is open neither sends it again nor forgets its clear. */
        life.Restart();
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());

        /* No collector ran for an hour. Runs of the log collector alone do not show that the counter stopped rising. */
        await life.AgeAsync(65);
        await life.PassAsync();
        await life.LogRunAsync("pg_deadlocks", 4, "SUCCESS", null);
        await life.PassAsync();
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());

        await life.SampleAsync(2, ("appdb", 9), ("otherdb", 4));
        await life.SampleAsync(1, ("appdb", 9), ("otherdb", 4));
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(1, await life.ClearsAsync());
        Assert.Equal(1, await life.FiresAsync());
    });

    /// <summary>PostgreSQL counts a deadlock that an exception handler caught and does not log it.</summary>
    [Fact]
    public Task ARiseThatTheReadLogDoesNotHold_IsSentAfterALaterRun() => RunAsync(async life =>
    {
        await life.SampleAsync(18, ("appdb", 7));
        await life.SampleAsync(12, ("appdb", 7));
        await life.SampleAsync(9, ("appdb", 2));
        await life.LogRunAsync("pg_deadlocks", 7, "SUCCESS", null);
        await life.PassAsync();
        await life.SampleAsync(4, ("appdb", 22));
        await life.PassAsync();
        Assert.Equal(0, await life.FiresAsync());

        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());
        var post = Assert.Single(life.Posts);
        Assert.Contains("appdb: 20", post, StringComparison.Ordinal);
        Assert.Contains("exception handler", post, StringComparison.Ordinal);

        /* The counted rises have left the hour, and a new one waits for a run that looks for its report: the alert goes on. */
        await life.AgeAsync(65);
        await life.SampleAsync(12, ("appdb", 22));
        await life.SampleAsync(8, ("appdb", 22));
        await life.LogRunAsync("pg_deadlocks", 7, "SUCCESS", null);
        await life.SampleAsync(3, ("appdb", 23));
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());

        /* The restart opens the cooldown. The sent rises are gone, so the new one is a new deadlock. */
        life.Restart();
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());
        Assert.Equal(2, await life.FiresAsync());
        Assert.Contains("appdb: 1", life.Posts[^1], StringComparison.Ordinal);
    });

    [Fact]
    public Task ALogThatCanBeReadAgain_DoesNotRepeatTheAlert_AndANewReportPages() => RunAsync(async life =>
    {
        await life.LogRunAsync("pg_deadlocks", 10, "PERMISSIONS", Reason);
        await life.SampleAsync(18, ("appdb", 7));
        await life.SampleAsync(12, ("appdb", 9));
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());

        /* The restart opens the cooldown, so only the saved state keeps the same deadlocks silent. */
        life.Restart();
        await life.ReportAsync(14, "ALREADYCOUNTED", "update a set x = 1");
        await life.LogRunAsync("pg_deadlocks", 5, "SUCCESS", null);
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());
        Assert.Equal(0, await life.ClearsAsync());

        await life.ReportAsync(3, "NEWREPORT", "delete from b where y = 2");
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        Assert.Equal(2, await life.FiresAsync());
        Assert.Equal(2, life.Posts.Count);
    });

    /// <summary>A collector that is refused waits up to an hour for its next run, so the newest run is often older than the rises.</summary>
    [Theory]
    [InlineData("PERMISSIONS", Reason)]
    [InlineData("SUCCESS", DarlingCollectorRunner.RdsDeadlockLogNotReachedNote)]
    public Task ALogThatNobodyReads_DoesNotHoldTheRisesBack(string status, string message) => RunAsync(async life =>
    {
        await life.LogRunAsync("pg_deadlocks", 55, status, message);
        await life.SampleAsync(50, ("appdb", 7));
        await life.SampleAsync(30, ("appdb", 9));
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());
        var post = Assert.Single(life.Posts);
        Assert.Contains("appdb: 2", post, StringComparison.Ordinal);
        Assert.Contains("cannot read the server log", post, StringComparison.Ordinal);

        /* The run is older than the hour by now, and the counter goes on rising. */
        await life.AgeAsync(50);
        await life.SampleAsync(40, ("appdb", 9));
        await life.SampleAsync(25, ("appdb", 10));
        await life.SampleAsync(1, ("appdb", 10));
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());

        await life.AgeAsync(65);
        await life.SampleAsync(2, ("appdb", 10));
        await life.SampleAsync(1, ("appdb", 10));
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(1, await life.ClearsAsync());
    });

    [Fact]
    public Task ARiseThatWaitsForTheLog_KeepsAnAlertOfAReportOpen() => RunAsync(async life =>
    {
        await life.SampleAsync(55, ("appdb", 7));
        await life.ReportAsync(50, "FIRSTREPORT", "update a set x = 1");
        await life.SampleAsync(49, ("appdb", 8));
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());

        /* The report has left the hour. A new deadlock is in the counter, and no run of the log collector followed it. */
        await life.AgeAsync(15);
        await life.SampleAsync(10, ("appdb", 8));
        await life.SampleAsync(5, ("appdb", 8));
        await life.LogRunAsync("pg_deadlocks", 4, "SUCCESS", null);
        await life.SampleAsync(1, ("appdb", 9));
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());

        await life.AgeAsync(3);
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        await life.PassAsync();
        Assert.Equal(0, await life.ClearsAsync());
        Assert.Equal(1, await life.FiresAsync());
    });

    /// <summary>The report left the hour a few minutes before the sample that counted it.</summary>
    [Fact]
    public Task ARiseWhoseReportLeftTheHour_IsNotSentFromTheCounter() => RunAsync(async life =>
    {
        await life.SampleAsync(63, ("appdb", 7));
        await life.SampleAsync(58, ("appdb", 8));
        await life.ReportAsync(61, "LEFTTHEHOUR", "update a set x = 1");
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();
        Assert.Equal(0, await life.FiresAsync());
    });

    /// <summary>The reports have left the hour and the log collector stopped. The counter still rose inside the hour.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    public Task AClearWithoutARun_SaysWhatTheCounterCounted(int rise) => RunAsync(async life =>
    {
        life.Restart(threshold: 3);
        await life.ReportAsync(50, "FIRST", "update a set x = 1");
        await life.ReportAsync(49, "SECOND", "update b set x = 1");
        await life.ReportAsync(48, "THIRD", "update c set x = 1");
        /* A clear needs two good runs after the newest report. */
        await life.LogRunAsync("pg_deadlocks", 45, "SUCCESS", null);
        await life.LogRunAsync("pg_deadlocks", 44, "SUCCESS", null);
        await life.PassAsync();
        Assert.Equal(1, await life.FiresAsync());

        await life.AgeAsync(90);
        await life.SampleAsync(30, ("appdb", 7));
        await life.SampleAsync(20, ("appdb", 7 + rise));
        await life.PassAsync();

        Assert.Equal(1, await life.FiresAsync());
        var text = Assert.Single(await life.ClearTextsAsync());
        Assert.Matches($@"\b{rise}\b", text);
        Assert.DoesNotContain("No deadlocks", text, StringComparison.Ordinal);
        Assert.Equal(rise < 3, text.Contains("below the threshold", StringComparison.Ordinal));
    });

    /// <summary>A report names no database. The counter does, when it rose in one database only and after the newest report.</summary>
    [Theory]
    [InlineData("appdb", 0, 8, true)]
    [InlineData("otherdb", 0, 8, false)]
    [InlineData("appdb", 1, 8, false)]
    [InlineData("otherdb", 1, 8, false)]
    [InlineData("appdb", 0, 3, false)]
    public Task ADatabaseRule_MutesReportsOfTheOnlyDatabaseThatHadDeadlocks(
        string ruleDatabase, int otherRise, int newestReportMinutesAgo, bool muted) => RunAsync(async life =>
    {
        life.MuteWith(new MuteRule
        {
            ServerName = ServerName, MetricName = OpenEngineAlerts.DeadlocksDetectedMetric, DatabasePattern = ruleDatabase,
        });
        await life.SampleAsync(20, ("appdb", 7), ("otherdb", 3));
        await life.SampleAsync(6, ("appdb", 9), ("otherdb", 3 + otherRise));
        await life.ReportAsync(10, "FIRSTREPORT", "update a set x = 1");
        /* The collector can store one report at each read of the log. */
        await life.ReportAsync(10, "FIRSTREPORT", "update a set x = 1");
        await life.ReportAsync(newestReportMinutesAgo, "SECONDREPORT", "delete from b where y = 2");
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();

        var (isMuted, text) = await life.OnlyFireAsync();
        Assert.Equal(muted, isMuted);
        Assert.Equal(muted ? 0 : 1, life.Posts.Count);

        /* The mute form offers the database only when a rule on it is checked against it. */
        var form = new AlertMuteContext();
        form.PopulateFromDetailText(text, OpenEngineAlerts.DeadlocksDetectedMetric);
        Assert.Equal(otherRise == 0 && newestReportMinutesAgo > 6 ? "appdb" : null, form.DatabaseName);
    });

    /// <summary>The first sample in the hour already counts the deadlock of the other database, so only an earlier sample shows its rise.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task ADatabaseRule_DoesNotMuteAReportOfAnotherDatabaseFromTheStartOfTheHour(bool sampledBefore) => RunAsync(async life =>
    {
        life.MuteWith(new MuteRule
        {
            ServerName = ServerName, MetricName = OpenEngineAlerts.DeadlocksDetectedMetric, DatabasePattern = "appdb",
        });
        if (sampledBefore)
        {
            await life.SampleAsync(64, ("appdb", 7), ("otherdb", 3));
        }

        await life.SampleAsync(50, ("appdb", 7), ("otherdb", 4));
        await life.SampleAsync(6, ("appdb", 9), ("otherdb", 4));
        await life.ReportAsync(55, "FIRSTREPORT", "update a set x = 1");
        await life.ReportAsync(10, "SECONDREPORT", "delete from b where y = 2");
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();

        var (isMuted, _) = await life.OnlyFireAsync();
        Assert.False(isMuted);
        Assert.Single(life.Posts);
    });

    /// <summary>Only one database rose, but its counter explains one of the two reports, or it was reset between the samples.</summary>
    [Theory]
    [InlineData(7, 8)]
    [InlineData(0, 2)]
    public Task ADatabaseRule_DoesNotMuteReportsThatTheCounterDoesNotExplain(int middle, int last) => RunAsync(async life =>
    {
        life.MuteWith(new MuteRule
        {
            ServerName = ServerName, MetricName = OpenEngineAlerts.DeadlocksDetectedMetric, DatabasePattern = "appdb",
        });
        await life.SampleAsync(20, ("appdb", 7), ("otherdb", 3));
        await life.SampleAsync(15, ("appdb", middle), ("otherdb", 3));
        await life.SampleAsync(6, ("appdb", last), ("otherdb", 3));
        await life.ReportAsync(10, "FIRSTREPORT", "update a set x = 1");
        await life.ReportAsync(8, "SECONDREPORT", "delete from b where y = 2");
        await life.LogRunAsync("pg_deadlocks", 1, "SUCCESS", null);
        await life.PassAsync();

        var (isMuted, _) = await life.OnlyFireAsync();
        Assert.False(isMuted);
        Assert.Single(life.Posts);
    });

    private static async Task RunAsync(Func<Life, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL deadlock alert tests.");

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
            await body(new Life(connection, dataSource, endpoint, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>One store and the service that runs over it.</summary>
    private sealed class Life
    {
        private const BindingFlags Flags = BindingFlags.NonPublic | BindingFlags.Instance;
        private readonly NpgsqlConnection _connection;
        private readonly NpgsqlDataSource _dataSource;
        private readonly CapturingWebhookEndpoint _endpoint;
        private readonly CancellationToken _ct;
        private DarlingWorker _worker = null!;
        private Func<Task> _pass = null!;

        public Life(NpgsqlConnection connection, NpgsqlDataSource dataSource, CapturingWebhookEndpoint endpoint, CancellationToken ct)
        {
            (_connection, _dataSource, _endpoint, _ct) = (connection, dataSource, endpoint, ct);
            Restart();
        }

        public IReadOnlyList<string> Posts => _endpoint.Bodies;

        public Task PassAsync() => _pass();

        public void MuteWith(MuteRule rule) =>
            typeof(DarlingWorker).GetField("_isAlertMuted", Flags)!.SetValue(_worker, (Func<AlertMuteContext, bool>)rule.Matches);

        /// <summary>Starts a new service over the same store.</summary>
        public void Restart(int? threshold = null)
        {
            var config = new DarlingConfig();
            config.Alerts.PgDeadlockCountThreshold = threshold ?? config.Alerts.PgDeadlockCountThreshold;
            config.Webhooks.GenericUrl = _endpoint.Url;
            var settings = new DarlingAlertSettings(config);
            var history = new PgAlertHistoryStore(_dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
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
                StoreForTests = _dataSource,
            };
            typeof(DarlingWorker).GetField("_alertDeliverer", Flags)!.SetValue(_worker, deliverer);
            typeof(DarlingWorker).GetField("_historyStore", Flags)!.SetValue(_worker, history);
            var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePgDeadlocksAsync", Flags)!;
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = ServerName },
                ConnectionString = "Host=unused",
                Target = new CollectorTargetInfo(),
                StorageName = ServerName,
                ServerId = ServerId,
            };
            var snapshot = new AlertServerSnapshot(Key, ServerName, true, null, null, false, false, null) { ServerId = ServerId };
            _pass = () => (Task)evaluate.Invoke(_worker, new object[] { runtime, snapshot, config, _ct })!;
        }

        /// <summary>Moves every stored row, and the reading the open alert remembers, back in time.</summary>
        public async Task AgeAsync(int minutes)
        {
            foreach (var table in new[] { "pg_database_stats", "collection_log" })
            {
                await DarlingMcpTestData.MoveRowsAsync(
                    _connection, _ct, $"collect.{table}", $"collection_time = collection_time - INTERVAL '{minutes} minutes'", $"server_id = {ServerId}");
            }

            await DarlingMcpTestData.MoveRowsAsync(
                _connection, _ct, "collect.pg_deadlocks",
                $"collection_time = collection_time - INTERVAL '{minutes} minutes', occurred_at = occurred_at - INTERVAL '{minutes} minutes'",
                $"server_id = {ServerId}");

            var readings = (ConcurrentDictionary<string, DateTime>)typeof(PgDeadlockAlert)
                .GetField("_newestPgDeadlockReading", Flags)!.GetValue(_worker.PgDeadlockAlertForTests)!;
            readings[Key] = readings[Key].AddMinutes(-minutes);
        }

        /// <summary>One sample of the counters and the run that stored it.</summary>
        public async Task SampleAsync(int minutesAgo, params (string Database, long Deadlocks)[] counters)
        {
            var sampledAt = Ago(minutesAgo);
            foreach (var (database, deadlocks) in counters)
            {
                await ExecAsync(
                    """
                    INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, deadlocks)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    """,
                    CollectionIdGenerator.Next(), sampledAt, ServerId, ServerName, database, deadlocks);
            }

            await LogRunAsync("pg_database_stats", minutesAgo, "SUCCESS", null);
        }

        public Task ReportAsync(int minutesAgo, string hash, string statement) => ExecAsync(
            """
            INSERT INTO collect.pg_deadlocks
                (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, victim_statement, graph_text)
            VALUES ($1, $2, $3, $4, $2, 1001, 2, $5, $6, $7)
            """,
            CollectionIdGenerator.Next(), Ago(minutesAgo), ServerId, ServerName, hash, statement,
            "Process 1001 waits for ShareLock on transaction 5; blocked by process 1002.\nProcess 1001: " + statement);

        public Task LogRunAsync(string collector, int minutesAgo, string status, string? message) => ExecAsync(
            """
            INSERT INTO collect.collection_log
                (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
            VALUES ($1, $2, $3, $4, $5, 10, $6, 0, NULLIF($7, ''))
            """,
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, Ago(minutesAgo).AddSeconds(5), status, message ?? "");

        public Task<long> FiresAsync() => CountAsync(OpenEngineAlerts.DeadlocksDetectedMetric);

        public Task<long> ClearsAsync() => CountAsync(OpenEngineAlerts.DeadlocksClearedTitle);

        public async Task<(bool Muted, string Text)> OnlyFireAsync()
        {
            await using var command = new NpgsqlCommand(
                "SELECT muted, COALESCE(detail_text, '') FROM config.config_alert_log WHERE server_id = $1 AND metric_name = $2", _connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(OpenEngineAlerts.DeadlocksDetectedMetric);
            await using var reader = await command.ExecuteReaderAsync(_ct);
            Assert.True(await reader.ReadAsync(_ct));
            var fire = (reader.GetBoolean(0), reader.GetString(1));
            Assert.False(await reader.ReadAsync(_ct));
            return fire;
        }

        public async Task<IReadOnlyList<string>> ClearTextsAsync()
        {
            await using var command = new NpgsqlCommand(
                "SELECT COALESCE(detail_text, '') FROM config.config_alert_log WHERE server_id = $1 AND metric_name = $2", _connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(OpenEngineAlerts.DeadlocksClearedTitle);
            var texts = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(_ct);
            while (await reader.ReadAsync(_ct))
            {
                texts.Add(reader.GetString(0));
            }

            return texts;
        }

        private async Task<long> CountAsync(string metric)
        {
            await using var command = new NpgsqlCommand(
                "SELECT COUNT(*) FROM config.config_alert_log WHERE server_id = $1 AND metric_name = $2", _connection);
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(metric);
            return (long)(await command.ExecuteScalarAsync(_ct))!;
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

        private static DateTime Ago(int minutes) => DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-minutes), DateTimeKind.Unspecified);
    }
}
