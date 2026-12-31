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
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7041: the Daily Health Report builds from rows the store holds. One SQL Server target with alerts, failed jobs and disk snapshots
/// inside and outside the 24-hour period: the report counts only the period's rows, leaves out resolutions, the report's own delivery rows
/// and step-level job failures, and lists only the volume under the low-disk bars.
/// </summary>
[Collection("live-postgres")]
public sealed class DailyHealthReportLiveTests
{
    private const int ServerId = -704_101;
    private const string ServerName = "darling-7041-sql";
    private const int NoVolumeServerId = -704_102;

    [Fact]
    public async Task Build_CountsOnlyThePeriod_AndReportsAlertsJobsAndLowDisk()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the #7041 Daily Health Report live test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* Alerts: two High CPU and one Blocking inside the period. Outside or not counted: a High CPU 30 hours ago, a resolution row,
               and the report's own delivery row. */
            await InsertAlertAsync(connection, ct, "High CPU", now.AddHours(-2));
            await InsertAlertAsync(connection, ct, "High CPU", now.AddHours(-5));
            await InsertAlertAsync(connection, ct, "Blocking", now.AddHours(-3));
            /* #7086: two Blocking rows were held back from paging (the Daily Digest carries them), so Blocking reads 3 with 2 held. */
            await InsertAlertAsync(connection, ct, "Blocking", now.AddHours(-4), "digest");
            await InsertAlertAsync(connection, ct, "Blocking", now.AddHours(-6), "digest");
            await InsertAlertAsync(connection, ct, "High CPU", now.AddHours(-30));
            await InsertAlertAsync(connection, ct, "High CPU Cleared", now.AddHours(-1));
            await InsertAlertAsync(connection, ct, DailyHealthReportBuilder.DeliveryMetricName, now.AddHours(-1));

            /* Jobs: "Nightly load" failed three times in the period, "Old job" 30 hours ago, "Fine job" succeeded, and "Step only" has a failed
               step but its job outcome (step 0) did not fail. */
            await InsertJobAsync(connection, ct, 1, "Nightly load", 0, 0, now.AddHours(-2));
            await InsertJobAsync(connection, ct, 2, "Nightly load", 0, 0, now.AddHours(-3));
            await InsertJobAsync(connection, ct, 3, "Nightly load", 0, 0, now.AddHours(-4));
            await InsertJobAsync(connection, ct, 4, "Old job", 0, 0, now.AddHours(-30));
            await InsertJobAsync(connection, ct, 5, "Fine job", 1, 0, now.AddHours(-1));
            await InsertJobAsync(connection, ct, 6, "Step only", 0, 1, now.AddHours(-1));

            /* Disk: at the newest snapshot in the period C: is half free and D: is 2 percent free. An older snapshot with E: nearly full is
               outside the period and must not appear. */
            await InsertVolumeAsync(connection, ct, 1, now.AddHours(-1), "C:\\", 100_000, 50_000);
            await InsertVolumeAsync(connection, ct, 2, now.AddHours(-1), "D:\\", 100_000, 2_000);
            await InsertVolumeAsync(connection, ct, 3, now.AddHours(-30), "E:\\", 100_000, 100);

            var data = await new DailyHealthReportBuilder(dataSource).BuildDataAsync(now, ct);

            var server = Assert.Single(data.Servers, s => s.ServerId == ServerId);
            Assert.Contains(ServerName, server.Name, StringComparison.Ordinal);
            Assert.Equal(
                new[] { ("Blocking", 3, 2), ("High CPU", 2, 0) },
                server.Alerts.Select(a => (a.Metric, a.Count, a.Held)).ToArray());
            var job = Assert.Single(server.FailedJobs);
            Assert.Equal(("Nightly load", 3), (job.JobName, job.Failures));
            Assert.Equal(now.AddHours(-2), job.LastFailureUtc);
            Assert.Equal("D:\\", Assert.Single(server.LowDisk).Volume);

            var rendered = DailyHealthReportBuilder.Render(data);
            Assert.Equal(data.Servers.Count, rendered.ServerCount);
            Assert.Contains(ServerName, rendered.Text, StringComparison.Ordinal);
            Assert.Contains("Blocking x3 (2 held), High CPU x2", rendered.Text, StringComparison.Ordinal);
            Assert.Contains("Blocking x3 (2 held)", rendered.Html, StringComparison.Ordinal);
            Assert.Contains("Nightly load", rendered.Html, StringComparison.Ordinal);
            Assert.StartsWith(data.Title + ": " + data.Servers.Count, rendered.Subject, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    /// <summary>
    /// #13309: the low disk list names a full fixed drive that holds no database files, from the newest run in the period. A drive that is
    /// also a volume is listed once, and a server with no volume lists no drive.
    /// </summary>
    [Fact]
    public async Task Build_ReportsAFullDriveWithoutDatabaseFiles_AndADriveThatIsAVolumeOnce()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the #13309 Daily Health Report live test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, NoVolumeServerId, "darling-13309-no-volume", ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            await InsertVolumeAsync(connection, ct, 1, now.AddHours(-1), "D:\\", 100_000, 50_000);
            await InsertVolumeAsync(connection, ct, 2, now.AddHours(-1), "E:\\", 100_000, 2_000);

            await InsertDriveAsync(connection, ct, 1, ServerId, now.AddHours(-2), "C:\\", 3_072m);
            await InsertDriveAsync(connection, ct, 2, ServerId, now.AddHours(-2), "D:\\", 50_000m);
            await InsertDriveAsync(connection, ct, 3, ServerId, now.AddHours(-2), "e:", 2_000m);
            await InsertDriveAsync(connection, ct, 4, ServerId, now.AddHours(-2), "G:\\", null);
            await InsertDriveAsync(connection, ct, 5, ServerId, now.AddHours(-3), "F:\\", 100m);
            await InsertDriveAsync(connection, ct, 6, NoVolumeServerId, now.AddHours(-2), "C:\\", 100m);

            var data = await new DailyHealthReportBuilder(dataSource).BuildDataAsync(now, ct);

            var server = Assert.Single(data.Servers, s => s.ServerId == ServerId);
            Assert.Equal(new[] { "C:\\", "E:\\" }, server.LowDisk.Select(d => d.Volume).Order(StringComparer.Ordinal).ToArray());
            Assert.Equal(3.0, server.LowDisk.Single(d => d.Volume == "C:\\").FreeGb);
            Assert.Empty(Assert.Single(data.Servers, s => s.ServerId == NoVolumeServerId).LowDisk);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    /// <summary>
    /// #8570: the failed-jobs read starts from an id read taken before the fleet read, so a server enabled between the two has a card
    /// the jobs read did not ask for. The id read here returns no servers, standing for every server enabled after it: the server's card
    /// still lists its failed job, read for the card itself.
    /// </summary>
    [Fact]
    public async Task Build_ReadsTheJobsOfACardTheIdReadMissed()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the Daily Health Report live test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await InsertJobAsync(connection, ct, 1, "Nightly load", 0, 0, now.AddHours(-2));

            var builder = new DailyHealthReportBuilder(dataSource, enabledServerIds: _ => Task.FromResult(new List<int>()));
            var data = await builder.BuildDataAsync(now, ct);

            var server = Assert.Single(data.Servers, s => s.ServerId == ServerId);
            var job = Assert.Single(server.FailedJobs);
            Assert.Equal(("Nightly load", 1), (job.JobName, job.Failures));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    /// <summary>
    /// The counts are aggregates over the whole period, not a count of the newest page. 20,500 alerts and 20,500 failed job outcomes
    /// (more than the 20,000 rows the report once read) spread over the period, plus a flood of failed steps that once used up the job
    /// page, are all counted, including the oldest rows at the start of the period.
    /// </summary>
    [Fact]
    public async Task Build_CountsEveryRowOfAFullPeriod_NotTheNewestPage()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the #7041 Daily Health Report live test.");

        const int rows = 20_500;
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* One row every 4 seconds back from 10 minutes ago, so the oldest sits near the start of the 24 hours. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, send_error, muted, dismissed, detail_text, context_json)
SELECT $1::timestamp - make_interval(secs => g * 4), $2, $3, 'Blocking', 1, 1, FALSE, 'none', NULL, FALSE, FALSE, NULL, NULL
FROM generate_series(1, $4::int) AS g",
                DarlingMcpTestData.Naive(now.AddMinutes(-10)), ServerId, ServerName, rows);

            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                         job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                         run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT $5 + g, $1::timestamp - make_interval(secs => g * 4), $2, $3, $5 + g,
       'Heavy job', 'Heavy job', true, 'cat', 0, 'step', 0,
       'The job failed.', $1::timestamp - make_interval(secs => g * 4), 5, 0, NULL
FROM generate_series(1, $4::int) AS g",
                DarlingMcpTestData.Naive(now.AddMinutes(-10)), ServerId, ServerName, rows, 8_000_000L);

            /* Newer failed steps (step 1) of the same job: not job outcomes, and newer than every outcome above. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                         job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                         run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT $5 + g, $1::timestamp - make_interval(secs => g), $2, $3, $5 + g,
       'Heavy job', 'Heavy job', true, 'cat', 1, 'step', 0,
       'The job failed.', $1::timestamp - make_interval(secs => g), 5, 0, NULL
FROM generate_series(1, $4::int) AS g",
                DarlingMcpTestData.Naive(now.AddMinutes(-5)), ServerId, ServerName, rows, 9_000_000L);

            var data = await new DailyHealthReportBuilder(dataSource).BuildDataAsync(now, ct);

            var server = Assert.Single(data.Servers, s => s.ServerId == ServerId);
            Assert.Equal(("Blocking", rows), (server.Alerts.Single().Metric, server.Alerts.Single().Count));
            Assert.Equal(rows, server.AlertTotal);
            var job = Assert.Single(server.FailedJobs);
            Assert.Equal(("Heavy job", rows), (job.JobName, job.Failures));
            Assert.Equal(now.AddMinutes(-10).AddSeconds(-4), job.LastFailureUtc);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, CleanupAsync);
        }
    }

    private static Task InsertAlertAsync(
        NpgsqlConnection connection, CancellationToken ct, string metric, DateTime at, string notificationType = "none") =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, send_error, muted, dismissed, detail_text, context_json)
VALUES ($1, $2, $3, $4, 1, 1, FALSE, $5, NULL, FALSE, FALSE, NULL, NULL)",
            DarlingMcpTestData.Naive(at), ServerId, ServerName, metric, notificationType);

    private static Task InsertJobAsync(NpgsqlConnection connection, CancellationToken ct, long id, string job, int runStatus, int stepId, DateTime at) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                       job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                       run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
              VALUES ($1,$2,$3,$4,$1,$5,$5,true,'cat',$6,'step',$7,$8,$9,5,0,NULL)",
            7_041_000L + id, at, ServerId, ServerName, job, stepId, runStatus, runStatus == 0 ? "The job failed." : "The job succeeded.", at);

    private static Task InsertVolumeAsync(NpgsqlConnection connection, CancellationToken ct, long id, DateTime at, string mount, double totalMb, double freeMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, volume_mount_point, volume_total_mb, volume_free_mb)
              VALUES ($1, $2, $3, $4, $5, $6, $7)",
            7_041_000L + id, at, ServerId, ServerName, mount, totalMb, freeMb);

    private static Task InsertDriveAsync(NpgsqlConnection connection, CancellationToken ct, long id, int serverId, DateTime at, string drive, decimal? freeMb) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO fixed_drive_stats (collection_id, collection_time, server_id, server_name, drive_path, free_mb)
              VALUES ($1, $2, $3, $4, $5, $6)",
            7_041_000L + id, at, serverId, ServerName, drive, (object?)freeMb ?? DBNull.Value);

    private static async Task CleanupAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_alert_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM job_history WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM database_size_stats WHERE server_id = $1", ServerId);
        foreach (var serverId in new[] { ServerId, NoVolumeServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM fixed_drive_stats WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
        }
    }
}
