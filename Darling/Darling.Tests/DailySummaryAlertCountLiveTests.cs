/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#14310: the calendar's alert count, read through the service and through the Viewer. Gated on DARLING_TEST_PG.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to CREATE and drop its
   own scratch database through ScratchPostgres. */
public sealed class DailySummaryAlertCountLiveTests
{
    private const int ServerId = 14310;

    [Fact]
    public async Task ADismissedOrRestoredAlert_MovesAClosedDaysCount_WhenBothCachesAreWarm() => await WithStoreAsync(async (scratch, connection, ct) =>
    {
        var today = DateTime.UtcNow.Date;
        DateTime from = today.AddDays(-9), to = today.AddDays(1);
        DateTime collected = today.AddDays(-7), quiet = today.AddDays(-6), alertOnly = today.AddDays(-5), dismissedOnly = today.AddDays(-4);
        await CollectAsync(connection, collected, ct);
        await CollectAsync(connection, quiet, ct);
        await AlertAsync(connection, collected.AddHours(3), "High CPU", dismissed: false, ct);
        await AlertAsync(connection, collected.AddHours(4), "Blocking Detected", dismissed: false, ct);
        await AlertAsync(connection, alertOnly.AddHours(3), "High CPU", dismissed: false, ct);
        await AlertAsync(connection, dismissedOnly.AddHours(3), "High CPU", dismissed: true, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        async Task AssertDaysAsync(params (DateTime Day, long Alerts)[] expected)
        {
            var service = await DarlingHealthReader.GetDailySummaryRangeAsync(dataSource, ServerId, from, to, cancellationToken: ct);
            Assert.Equal(expected, service.Rows.Select(row => (row.SummaryDate, row.AlertCount)));
            var screen = await viewer.GetDailySummaryRangeAsync(ServerId, from, to, ct);
            Assert.Equal(expected, screen.Select(row => (row.SummaryDate, (long)row.AlertCount)));
        }

        await AssertDaysAsync((collected, 2), (quiet, 0), (alertOnly, 1));

        await SetDismissedAsync(connection, collected.AddHours(3), true, ct);
        await SetDismissedAsync(connection, alertOnly.AddHours(3), true, ct);
        await SetDismissedAsync(connection, dismissedOnly.AddHours(3), false, ct);
        await AssertDaysAsync((collected, 1), (quiet, 0), (dismissedOnly, 1));

        await SetDismissedAsync(connection, collected.AddHours(3), false, ct);
        await SetDismissedAsync(connection, alertOnly.AddHours(3), false, ct);
        await AssertDaysAsync((collected, 2), (quiet, 0), (alertOnly, 1), (dismissedOnly, 1));
    });

    [Fact]
    public async Task TheCount_LeavesOutWhatTheClassifierCallsARecovery() => await WithStoreAsync(async (scratch, connection, ct) =>
    {
        /* One name a day, so a wrong day names its metric. */
        (string Metric, bool Fire)[] names =
        [
            ("External:src:certificate Renewed soon", true),
            ("External:src:backup_Resolved", true),
            ("External:src:disk Resolved", false),
            ("External Alerts Not Delivered", true),
            ("External Alerts Delivered Again", false),
            ("Web TLS Certificate Renewed", false),
            ("Instance Restarted", true),
            ("Agent Restarted", false),
            ("Blocking Cleared", false),
            ("AG Replica Reconnected", false),
        ];
        var first = DateTime.UtcNow.Date.AddDays(-names.Length);
        for (var i = 0; i < names.Length; i++)
        {
            Assert.Equal(!names[i].Fire, AlertMetricClassifier.IsResolution(names[i].Metric));
            await CollectAsync(connection, first.AddDays(i), ct);
            await AlertAsync(connection, first.AddDays(i).AddHours(3), names[i].Metric, dismissed: false, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        /* asOfNow false reads the range statement alone, true reads it with the counts laid over. */
        foreach (var asOfNow in new[] { false, true })
        {
            var range = await DarlingHealthReader.GetDailySummaryRangeAsync(
                dataSource, ServerId, first, first.AddDays(names.Length), asOfNow: asOfNow, cancellationToken: ct);
            Assert.Equal(
                names.Select(name => (name.Metric, name.Fire ? 1L : 0L)),
                range.Rows.Select(row => (names[(row.SummaryDate - first).Days].Metric, row.AlertCount)));
        }
    });

    private static Task CollectAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ($1, $2, 's', 'wait_stats', $3, 'SUCCESS')",
            CollectionIdGenerator.Next(), ServerId, day.AddHours(1));

    private static Task AlertAsync(NpgsqlConnection connection, DateTime at, string metric, bool dismissed, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed) VALUES ($1, $2, 's', $3, 1, 1, $4)",
            at, ServerId, metric, dismissed);

    private static Task SetDismissedAsync(NpgsqlConnection connection, DateTime at, bool dismissed, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config_alert_log SET dismissed = $3 WHERE server_id = $1 AND alert_time = $2", ServerId, at, dismissed);

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live #14310 calendar alert count tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
