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
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10088: a failed Dismiss, Dismiss All or mute save wrote the driver's own message into the status line. Each now says it in plain
/// words (the driver's text goes to the Viewer log), the way #9365 did for a failed refresh.
/// </summary>
public sealed class ViewerAlertActionFailureTests
{
    /// <summary>A data service on a store that closes every connection: it builds without connecting, and every read or write fails with the driver's text.</summary>
    private static readonly string DeadStore = FastFailingStore.Endpoint + ";Username=x;Password=x;Database=x;Timeout=2";

    private static ViewerAlertRow Row() => new()
    {
        AlertTime = DateTime.UtcNow, ServerId = 1, ServerName = "alpha", MetricName = "CPU", CurrentValue = 1, ThresholdValue = 1, AlertSent = true,
        NotificationType = "email", Muted = false,
    };

    /// <summary>What the driver says for the same write, so the test can prove the status never carries it.</summary>
    private static async Task<string> DriverTextAsync(ViewerDataService data)
    {
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => data.DismissAlertsAsync([Row()]));
        return ex.Message;
    }

    private static void AssertPlainWords(List<string> statuses, string driverText, string expectedStart)
    {
        var status = Assert.Single(statuses);
        Assert.StartsWith(expectedStart, status);
        Assert.EndsWith("The Viewer log has the cause.", status);
        Assert.False(string.IsNullOrWhiteSpace(driverText));
        Assert.DoesNotContain(driverText, status);
    }

    [Fact]
    public async Task AFailedDismissSelected_ShowsPlainWords_NotTheDriversText()
    {
        var data = new ViewerDataService(DeadStore);
        var driverText = await DriverTextAsync(data);
        var statuses = new List<string>();

        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(data);
            tab.StatusChanged += statuses.Add;
            await tab.DismissSelectedAsync([Row()]);
        });

        AssertPlainWords(statuses, driverText, "Could not dismiss the selected alerts");
    }

    [Fact]
    public async Task AFailedDismissAll_ShowsPlainWords_NotTheDriversText()
    {
        var data = new ViewerDataService(DeadStore);
        var driverText = await DriverTextAsync(data);
        var statuses = new List<string>();

        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(data);
            tab.StatusChanged += statuses.Add;
            await tab.DismissAllAsync([Row()], dismissShownRows: true);
        });

        AssertPlainWords(statuses, driverText, "Could not dismiss the alerts");
    }

    [Fact]
    public async Task AFailedMuteSave_ShowsPlainWords_NotTheDriversText()
    {
        var data = new ViewerDataService(DeadStore);
        var driverText = await DriverTextAsync(data);
        var statuses = new List<string>();

        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(data);
            tab.StatusChanged += statuses.Add;
            await tab.SaveMuteRuleAsync(new MuteRule { Id = "r1", Enabled = true, CreatedAtUtc = DateTime.UtcNow, MetricName = "CPU" });
        });

        AssertPlainWords(statuses, driverText, "Could not save the mute rule");
    }

    [Fact]
    public async Task AFailedDismiss_KeepsALineOnTheTab_ThatARefreshDoesNotClear()
    {
        var data = new ViewerDataService(DeadStore);
        var driverText = await DriverTextAsync(data);
        var statuses = new List<string>();
        string? afterFailure = null;
        string? afterRefresh = null;
        string? afterMute = null;

        StaTestThread.Run(async () =>
        {
            var tab = new AlertsHistoryTab();
            tab.Initialize(data);
            tab.StatusChanged += statuses.Add;
            await tab.DismissSelectedAsync([Row()]);
            afterFailure = tab.ActionFailureText;

            /* The next refresh replaces the status line within a minute: the tab's own line must stay. */
            await tab.RefreshAlertsAsync();
            afterRefresh = tab.ActionFailureText;

            /* A newer failure replaces the text. */
            await tab.SaveMuteRuleAsync(new MuteRule { Id = "r1", Enabled = true, CreatedAtUtc = DateTime.UtcNow, MetricName = "CPU" });
            afterMute = tab.ActionFailureText;
        });

        Assert.NotNull(afterFailure);
        Assert.StartsWith("Could not dismiss the selected alerts", afterFailure);
        Assert.DoesNotContain(driverText, afterFailure);
        Assert.Equal(afterFailure, afterRefresh);
        Assert.StartsWith("Could not save the mute rule", afterMute);
    }

    [Fact]
    public void AReadOnlyViewer_KeepsItsOwnWords_BecauseTheyNameTheFix()
    {
        var failure = new ViewerReadOnlyException(new InvalidOperationException("permission denied for table mute_rules"));

        var status = ViewerRefreshFailure.ActionFailed("AlertToasts", "Snooze of CPU on alpha", "Could not snooze CPU on alpha, so it will keep alerting.", failure);

        Assert.Equal(failure.Message, status);
        Assert.DoesNotContain("permission denied", status);
    }
}
