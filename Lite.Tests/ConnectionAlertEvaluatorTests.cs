/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>A server that came back while Lite was closed gets the "Server Restored" the earlier run still owes it.</summary>
public sealed class ConnectionAlertEvaluatorTests : IClassFixture<SharedDuckDbFixture>
{
    private const string ServerId = "6f1c2d3e-0000-4000-8000-00000000000a";
    private const int HistoryId = 7;
    private static readonly DateTime Start = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

    private readonly DuckDbInitializer _duckDb;

    public ConnectionAlertEvaluatorTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>A history whose reads the test answers, one by one.</summary>
    private sealed class HeldHistory : IAlertHistoryStore
    {
        public List<TaskCompletionSource<AlertHistoryStanding>> Reads { get; } = new();

        public TaskCompletionSource<bool> ReadStarted { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void ExpectAnotherRead() => ReadStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);

        public Task<AlertHistoryStanding> GetStandingAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
        {
            var read = new TaskCompletionSource<AlertHistoryStanding>(TaskCreationOptions.RunContinuationsAsynchronously);
            Reads.Add(read);
            ReadStarted.SetResult(true);
            return read.Task;
        }
    }

    private static AlertHistoryStanding OpenOutage() => AlertHistoryStanding.Of(new AlertHistoryFire(Start.AddHours(-1), 0, null));

    /// <summary>The window's part of a check for one server, counting the notices by name.</summary>
    private sealed class Run
    {
        private readonly ConnectionAlertEvaluator _alerts;

        public Run(IAlertHistoryStore history) =>
            _alerts = new ConnectionAlertEvaluator(history, () => TimeSpan.FromMinutes(30), () => Start);

        public List<string> Sent { get; } = new();

        /// <summary>What the window finds when the read answers: the server exists, is enabled and is online.</summary>
        public bool StillOnline { get; set; } = true;

        public void Forget() => _alerts.Forget(ServerId);

        /// <summary>One check. The task ends when the history read it started, if any, was used.</summary>
        public Task Check(bool online)
        {
            var check = _alerts.Judge(ServerId, HistoryId, online, "down", new ConnectionAlertSettings(true, false, 0));
            if (check.Notice is { } notice)
            {
                Sent.Add(notice.MetricName);
            }

            var asked = check.AskHistory ? AskAsync() : Task.CompletedTask;
            _alerts.Store(ServerId, online);
            return asked;
        }

        private async Task AskAsync()
        {
            if (await _alerts.EndedWhileClosedAsync(ServerId, HistoryId, () => StillOnline) is { } notice)
            {
                Sent.Add(notice.MetricName);
            }
        }
    }

    private async Task InsertAsync(DateTime at, string metric, bool muted = false, int serverId = HistoryId)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted)
VALUES ($1, $2, 'Srv', $3, 0, 0, $4, 'email', NULL, $5)";
        cmd.Parameters.Add(new DuckDBParameter { Value = at });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = metric });
        cmd.Parameters.Add(new DuckDBParameter { Value = !muted });
        cmd.Parameters.Add(new DuckDBParameter { Value = muted });
        await cmd.ExecuteNonQueryAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServerThatCameBackWhileLiteWasClosed_GetsOneServerRestored(bool muted)
    {
        await InsertAsync(Start.AddHours(-1), ConnectionAlertEvaluator.UnreachableMetric, muted);
        var run = new Run(new DuckDbAlertHistoryStore(_duckDb));

        await run.Check(online: true);
        await run.Check(online: true);

        Assert.Equal(new[] { ConnectionAlertEvaluator.RestoredMetric }, run.Sent);
    }

    [Fact]
    public async Task AnOutageTheHistoryAlreadyClosed_OrOfAnotherServer_SendsNothing()
    {
        await InsertAsync(Start.AddHours(-2), ConnectionAlertEvaluator.UnreachableMetric);
        await InsertAsync(Start.AddHours(-1), ConnectionAlertEvaluator.RestoredMetric);
        await InsertAsync(Start.AddHours(-1), ConnectionAlertEvaluator.UnreachableMetric, serverId: HistoryId + 1);
        var run = new Run(new DuckDbAlertHistoryStore(_duckDb));

        await run.Check(online: true);

        Assert.Empty(run.Sent);
    }

    [Fact]
    public async Task AServerStillDownAfterTheRestart_ThenOnline_GetsOneServerRestored()
    {
        await InsertAsync(Start.AddHours(-1), ConnectionAlertEvaluator.UnreachableMetric);
        var run = new Run(new DuckDbAlertHistoryStore(_duckDb));

        await run.Check(online: false);
        await run.Check(online: true);
        await run.Check(online: true);

        Assert.Equal(new[] { ConnectionAlertEvaluator.RestoredMetric }, run.Sent);
    }

    [Theory]
    [InlineData("removed")]
    [InlineData("disabled")]
    [InlineData("offline")]
    public async Task AServerThatLeftDuringTheRead_GetsNothingFromIt(string change)
    {
        var history = new HeldHistory();
        var run = new Run(history);
        var check = run.Check(online: true);
        await history.ReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        if (change == "removed") run.Forget();
        if (change == "disabled") run.StillOnline = false;
        if (change == "offline") await run.Check(online: false);
        history.Reads[0].SetResult(OpenOutage());
        await check;

        Assert.DoesNotContain(ConnectionAlertEvaluator.RestoredMetric, run.Sent);
    }

    [Fact]
    public async Task AFailedRead_IsTriedAgainAtTheNextCheck()
    {
        var history = new HeldHistory();
        var run = new Run(history);
        var first = run.Check(online: true);
        await history.ReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        /* A check while the read runs starts no second one. */
        await run.Check(online: true);
        Assert.Single(history.Reads);
        history.Reads[0].SetException(new InvalidOperationException("history is down"));
        await first;
        Assert.Empty(run.Sent);

        history.ExpectAnotherRead();
        var second = run.Check(online: true);
        await history.ReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        history.Reads[1].SetResult(OpenOutage());
        await second;

        Assert.Equal(new[] { ConnectionAlertEvaluator.RestoredMetric }, run.Sent);
    }
}
