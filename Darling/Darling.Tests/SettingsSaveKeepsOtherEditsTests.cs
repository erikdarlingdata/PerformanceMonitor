/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13500: a Settings save writes what was changed in the window and leaves another writer's change alone.</summary>
[Collection("live-postgres")]
public sealed class SettingsSaveKeepsOtherEditsTests
{
    [Fact]
    public async Task ASave_WritesOnlyWhatTheWindowChanged()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the settings save test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.UpsertAlertSettingsAsync(AlertSettingsRow.Defaults(), ct);
        await viewer.UpsertNotificationAsync(new NotificationRow { SmtpHost = "mail.example.test", SmtpPort = 25, SmtpRecipients = "a@example.test" }, ct);
        await ExecAsync("INSERT INTO config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING");

        /* The window opens, then another writer changes one column of each row. */
        var alertOpened = (await viewer.GetAlertSettingsAsync(ct))!;
        var alert = (await viewer.GetAlertSettingsAsync(ct))!;
        var notifyOpened = (await viewer.GetNotificationAsync(ct))!;
        var notify = (await viewer.GetNotificationAsync(ct))!;
        var serviceOpened = (await viewer.GetServiceConfigAsync(ct))!;
        var service = (await viewer.GetServiceConfigAsync(ct))!;
        await ExecAsync("UPDATE config_alert_settings SET cpu_threshold_percent = 61, excluded_databases = ARRAY['Sales,2024'] WHERE id = 1");
        await ExecAsync("UPDATE config_notification SET email_cooldown_minutes = 47, smtp_port = 465, slack_url = 'other', slack_proxy = 'other-proxy' WHERE id = 1");
        await ExecAsync("UPDATE config_service SET max_concurrent_sweeps = 7 WHERE id = 1");

        alert.DeadlockCountThreshold = alertOpened.DeadlockCountThreshold + 3;
        notify.SmtpRecipients = "b@example.test";
        notify.TeamsUrl = "https://teams.example.test/hook";
        service.QueryStoreFetchTopN = serviceOpened.QueryStoreFetchTopN + 5;
        await viewer.SaveAlertSettingsAsync(alertOpened, alert, ct);
        await viewer.SaveNotificationCheckingSigningKeysAsync(notifyOpened, notify, (_, _, _) => null, ct);
        await viewer.SaveServiceFlagsAsync(serviceOpened, service, ct);

        var savedAlert = (await viewer.GetAlertSettingsAsync(ct))!;
        Assert.Equal((61, alert.DeadlockCountThreshold), (savedAlert.CpuThresholdPercent, savedAlert.DeadlockCountThreshold));
        Assert.Equal(new[] { "Sales,2024" }, savedAlert.ExcludedDatabases);
        var savedNotify = (await viewer.GetNotificationAsync(ct))!;
        Assert.Equal((47, 465, "other", "other-proxy"), (savedNotify.EmailCooldownMinutes, savedNotify.SmtpPort, savedNotify.SlackUrl, savedNotify.SlackProxy));
        Assert.Equal(("b@example.test", "https://teams.example.test/hook"), (savedNotify.SmtpRecipients, savedNotify.TeamsUrl));
        var savedService = (await viewer.GetServiceConfigAsync(ct))!;
        Assert.Equal((7, service.QueryStoreFetchTopN), (savedService.MaxConcurrentSweeps, savedService.QueryStoreFetchTopN));

        async Task ExecAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>Another writer raises a warning that the window's own critical would fall below: the store gets the pair the window checked. A pair that stays in order keeps both values.</summary>
    [Fact]
    public async Task AWarningAndItsCritical_KeepBothWritersValues_UnlessTheirOrderWouldBreak()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the settings save test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var stored = AlertSettingsRow.Defaults();
        (stored.BlockingWarnPerHour, stored.BlockingCriticalPerHour) = (10, 50);
        (stored.RunnableQueueWarningPerScheduler, stored.RunnableQueueCriticalPerScheduler) = (5, 30);
        (stored.WaitPileupWarningRequests, stored.WaitPileupCriticalRequests) = (5, 10);
        await viewer.UpsertAlertSettingsAsync(stored, ct);

        var opened = (await viewer.GetAlertSettingsAsync(ct))!;
        var edited = (await viewer.GetAlertSettingsAsync(ct))!;
        await using (var other = new NpgsqlCommand(
            "UPDATE config_alert_settings SET blocking_warn_per_hour = 40, runnable_queue_warning_per_scheduler = 20, wait_pileup_critical_requests = 20, cpu_threshold_percent = 61 WHERE id = 1", connection))
        {
            await other.ExecuteNonQueryAsync(ct);
        }

        edited.BlockingCriticalPerHour = 30;
        edited.RunnableQueueCriticalPerScheduler = 12;
        edited.WaitPileupWarningRequests = 6;
        await viewer.SaveAlertSettingsAsync(opened, edited, ct);

        var saved = (await viewer.GetAlertSettingsAsync(ct))!;
        Assert.Equal((10d, 30d), (saved.BlockingWarnPerHour, saved.BlockingCriticalPerHour));
        Assert.Equal((5, 12), (saved.RunnableQueueWarningPerScheduler, saved.RunnableQueueCriticalPerScheduler));
        Assert.Equal((6, 20), (saved.WaitPileupWarningRequests, saved.WaitPileupCriticalRequests));
        Assert.Equal(61, saved.CpuThresholdPercent);
    }

    /// <summary>The password is sealed for its host, port, SSL flag and user name, so the five are never mixed from two writers.</summary>
    [Fact]
    public async Task ASealedPassword_IsSavedWithTheValuesItWasSealedFor()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the settings save test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.UpsertNotificationAsync(new NotificationRow { SmtpHost = "mail.example.test", SmtpPort = 25 }, ct);
        var opened = (await viewer.GetNotificationAsync(ct))!;
        var edited = (await viewer.GetNotificationAsync(ct))!;
        await using (var command = new NpgsqlCommand("UPDATE config_notification SET smtp_port = 465 WHERE id = 1", connection))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        edited.SmtpEncryptedPassword = "sealed-for-port-25";
        await viewer.SaveNotificationCheckingSigningKeysAsync(opened, edited, (_, _, _) => null, ct);

        var saved = (await viewer.GetNotificationAsync(ct))!;
        Assert.Equal((25, "sealed-for-port-25"), (saved.SmtpPort, saved.SmtpEncryptedPassword));
    }

    [Fact]
    public async Task ASlowPause_IsFollowedPastAFailedRead_UntilItIsDone_AndGivesTheRealState()
    {
        var reads = new Queue<Func<CommandResult?>>(
        [
            () => new CommandResult("running", null, null),
            () => throw new InvalidOperationException("the store is away"),
            () => new CommandResult(ViewerDataService.StatusSucceeded, null, null),
        ]);

        var (result, paused) = await ViewerDataService.FollowPauseAsync(
            () => Task.FromResult(reads.Dequeue()()),
            () => Task.FromResult<ServiceConfigRow?>(new ServiceConfigRow { Paused = true }),
            () => Task.CompletedTask);

        Assert.Empty(reads);
        Assert.Equal(ViewerDataService.StatusSucceeded, result!.Status);
        Assert.True(paused);
    }
}
