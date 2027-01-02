/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>A request is resolved by the clears of its own alerts only, and an alert after the mark makes it live again (#14635).</summary>
public sealed class InvestigationResolvedMatchLiveTests
{
    private const string Metric = "High CPU";

    private static readonly DateTime T0 = new(DateTime.UtcNow.AddHours(-1).Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond,
        DateTimeKind.Utc);

    /// <summary>The store's clock. Null is the real one, which the deliverer stamps its alerts with.</summary>
    private DateTime? _now;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoSubjectsOfOneMetric_AreResolvedOnlyWhenEachHasItsOwnClear(bool firstClearsBeforeTheSecondFires)
    {
        await RunAsync(async (store, source, connection, ct) =>
        {
            var history = new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
            var settings = new DarlingAlertSettings(new DarlingConfig
            {
                NotificationRoutes = new[]
                {
                    new NotificationRoute(1, AlertFamily.Performance, "", "", "", "", "", Enabled: true)
                    { AgentLevel = NotificationRoute.AgentLevelInvestigate },
                },
            });
            var deliverer = new DarlingAlertDeliverer(settings, history,
                new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history),
                NullLogger.Instance, investigationDispatcher: new InvestigationDispatcher(store, settings, NullLogger.Instance));
            Task Fire(string subject) => deliverer.DeliverAsync(
                new AlertOutcome("7", "srv-7", Metric, "3", "1", null, "detail", NumericCurrentValue: 3, NumericThresholdValue: 1,
                    Muted: false, Severity: null) { Subject = subject }, ct);
            Task Clear(string subject) => history.RecordAlertAsync(AlertResolutionRecords.BuildResolutionRecord(
                new AlertResolution("7", "srv-7", Metric, "CPU Resolved", "back to normal") { Subject = subject })
                with { AlertTimeUtc = DateTime.UtcNow });

            await Fire("A");
            if (firstClearsBeforeTheSecondFires)
            {
                await Clear("A");
                await Fire("B");
            }
            else
            {
                await Fire("B");
                await Clear("A");
            }

            Assert.Equal("1|2", await ScalarAsync(connection,
                "SELECT count(DISTINCT request_id) || '|' || count(*) FROM config.investigation_request_alerts", ct));
            Assert.Equal(0, (await store.SweepAsync(ct)).Resolved);

            await Clear("B");
            Assert.Equal(1, (await store.SweepAsync(ct)).Resolved);
        });
    }

    [Fact]
    public async Task AnAlertAfterTheMark_IsDelivered_AndTheNextClearMarksTheRequestOnceMore()
    {
        await RunAsync(async (store, _, connection, ct) =>
        {
            _now = T0;
            var id = (await store.OpenOrJoinAsync(Alert(T0, 7, "srv-7"), ct)).RequestId!.Value;
            await ClearAsync(connection, T0.AddMinutes(1), 7, "srv-7", ct);
            _now = T0.AddMinutes(2);
            Assert.Equal(1, (await store.SweepAsync(ct)).Resolved);
            Assert.True(await IsResolvedAsync(connection, id, ct));

            _now = T0.AddMinutes(3);
            var again = await store.OpenOrJoinAsync(Alert(_now.Value, 7, "srv-7"), ct);
            Assert.Equal((InvestigationOpenOutcome.Joined, id, true), (again.Outcome, again.RequestId!.Value, again.Evented));
            Assert.Contains(InvestigationEvents.Joined,
                (await store.PendingDeliveriesAsync(T0.AddMinutes(-1), 100, ct)).Select(p => p.Event));
            Assert.False(await IsResolvedAsync(connection, id, ct));
            Assert.Equal(0, (await store.SweepAsync(ct)).Resolved);

            /* The request is live, so one more alert of the same kind is no news. */
            _now = T0.AddMinutes(4);
            Assert.False((await store.OpenOrJoinAsync(Alert(_now.Value, 7, "srv-7"), ct)).Evented);

            await ClearAsync(connection, T0.AddMinutes(5), 7, "srv-7", ct);
            _now = T0.AddMinutes(6);
            Assert.Equal(1, (await store.SweepAsync(ct)).Resolved);
            _now = T0.AddMinutes(7);
            Assert.Equal(0, (await store.SweepAsync(ct)).Resolved);
            Assert.True(await IsResolvedAsync(connection, id, ct));
            Assert.Equal("2", await ScalarAsync(connection,
                $"SELECT count(*) FROM config.investigation_journal WHERE event = 'resolved' AND request_id = '{id}'", ct));
        });
    }

    [Fact]
    public async Task AClearOfOneUnregisteredServer_DoesNotResolveTheRequestOfAnother()
    {
        await RunAsync(async (store, _, connection, ct) =>
        {
            _now = T0;
            var a = (await store.OpenOrJoinAsync(Alert(T0, 0, "box-a"), ct)).RequestId!.Value;
            var b = (await store.OpenOrJoinAsync(Alert(T0, 0, "box-b"), ct)).RequestId!.Value;
            Assert.NotEqual(a, b);

            await ClearAsync(connection, T0.AddMinutes(1), 0, "box-a", ct);
            _now = T0.AddMinutes(2);
            Assert.Equal(1, (await store.SweepAsync(ct)).Resolved);
            Assert.Equal((true, false), (await IsResolvedAsync(connection, a, ct), await IsResolvedAsync(connection, b, ct)));
        });
    }

    [Fact]
    public async Task AnAlertThatJoinsWhileTheSweepWorks_KeepsItsRequestLive()
    {
        await RunAsync(async (store, source, connection, ct) =>
        {
            _now = T0;
            var joined = (await store.OpenOrJoinAsync(Alert(T0, 7, "srv-7"), ct)).RequestId!.Value;
            var other = (await store.OpenOrJoinAsync(Alert(T0, 8, "srv-8"), ct)).RequestId!.Value;
            await ClearAsync(connection, T0.AddMinutes(1), 7, "srv-7", ct);
            await ClearAsync(connection, T0.AddMinutes(1), 8, "srv-8", ct);
            _now = T0.AddMinutes(3);

            /* The join's transaction: the group lock, then the alert row and the newer last alert. */
            await using var join = await connection.BeginTransactionAsync(ct);
            await using (var groupLock = new NpgsqlCommand(InvestigationRequestStore.GroupLockSql, connection, join))
            {
                groupLock.Parameters.AddWithValue(7);
                groupLock.Parameters.AddWithValue("resources");
                groupLock.Parameters.AddWithValue("srv-7");
                groupLock.Parameters.AddWithValue("");
                await groupLock.ExecuteNonQueryAsync(ct);
            }

            var sweep = Task.Run(() => store.SweepAsync(ct), ct);
            await using var watcher = await source.OpenConnectionAsync(ct);
            await using var waiting = new NpgsqlCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                + "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))", watcher);
            TestWait.WaitUntil(() => sweep.IsCompleted || waiting.ExecuteScalar() is true, TimeSpan.FromSeconds(20));

            await using (var add = new NpgsqlCommand(
                "WITH a AS (INSERT INTO config.investigation_request_alerts (request_id, alert_time, server_id, metric_name) "
                + "VALUES ($1, $2, 7, $3)) "
                + "UPDATE config.investigation_requests SET last_alert_at = $2, alert_count = alert_count + 1 WHERE request_id = $1",
                connection, join))
            {
                add.Parameters.AddWithValue(joined);
                add.Parameters.AddWithValue(T0.AddMinutes(2));
                add.Parameters.AddWithValue(Metric);
                await add.ExecuteNonQueryAsync(ct);
            }

            await join.CommitAsync(ct);
            var result = await sweep.WaitAsync(TimeSpan.FromSeconds(30), ct);

            Assert.Empty(result.Failures);
            Assert.Equal(other.ToString(), await ScalarAsync(connection,
                "SELECT string_agg(request_id::text, ',') FROM config.investigation_journal WHERE event = 'resolved'", ct));
            Assert.Equal(1, result.Resolved);
        });
    }

    private static InvestigationAlert Alert(DateTime at, int serverId, string serverName) =>
        new(1, serverId, serverName, "resources", Metric, at, Array.Empty<string>(), null, 50, 500, LeaseMinutes: 15, ExpiryMinutes: 240);

    private static async Task ClearAsync(NpgsqlConnection connection, DateTime at, int serverId, string serverName, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, context_json) "
            + "VALUES ($1, $2, $3, 'CPU Resolved', 0, 0, $4)", connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(AlertResolutionRecords.ResolutionContextJson(null, Metric));
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The answer the session kill's check reads.</summary>
    private static async Task<bool> IsResolvedAsync(NpgsqlConnection connection, Guid id, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(InvestigationRequestStore.RequestResolvedSql, connection);
        command.Parameters.AddWithValue(id);
        return await command.ExecuteScalarAsync(ct) is true;
    }

    private async Task RunAsync(Func<InvestigationRequestStore, NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the investigation resolved match live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(storeString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(storeString);
        await body(new InvestigationRequestStore(source, 30, () => _now ?? DateTime.UtcNow), source, connection, ct);
    }

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }
}
