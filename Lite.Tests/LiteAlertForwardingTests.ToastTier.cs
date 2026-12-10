/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using System.Windows.Controls;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10092: the toast prints its icon's word, so the icon has to be the tier the alert fired at, the one the Alert History row
/// (and the Viewer's toast) read. By name alone, a Warning-graded Poison Wait toast said "Critical" over a row that said "Warning".
/// </summary>
public partial class LiteAlertForwardingTests
{
    private static async Task<(BalloonIcon Icon, string Title)> ToastWordFor(string metric, AlertSeverityLevel? graded)
    {
        var (deliverer, toasts, _) = BuildDeliverer();
        var context = graded is null ? null : new AlertContext { SeverityOverride = graded };

        await deliverer.DeliverAsync(Outcome(metric, context: context));

        var icon = Assert.Single(toasts).Icon;
        var title = StaTestThread.Run(() => ((TextBlock)new SnoozeBalloon(metric, "message", icon, Name, metric, null!, () => { }).FindName("TitleText")).Text);
        return (icon, title);
    }

    [Fact]
    public async Task Deliverer_Toast_SaysTheTierTheAlertFiredAt_NotTheTierItsNameImplies()
    {
        Assert.Equal((BalloonIcon.Warning, "Warning: Poison Wait"), await ToastWordFor("Poison Wait", AlertSeverityLevel.Warning));
        Assert.Equal((BalloonIcon.Error, "Critical: Poison Wait"), await ToastWordFor("Poison Wait", AlertSeverityLevel.Critical));
        /* The other direction: a metric whose name is an ordinary warning, graded Critical at its fire site (low disk). */
        Assert.Equal((BalloonIcon.Error, "Critical: Volume Free Space"), await ToastWordFor("Volume Free Space", AlertSeverityLevel.Critical));
    }

    [Fact]
    public async Task Deliverer_Toast_WithNoGradedTier_KeepsTheByNameIcon()
    {
        Assert.Equal((BalloonIcon.Error, "Critical: Poison Wait"), await ToastWordFor("Poison Wait", null));
        Assert.Equal((BalloonIcon.Error, "Critical: Deadlocks Detected"), await ToastWordFor("Deadlocks Detected", null));
        Assert.Equal((BalloonIcon.Warning, "Warning: High CPU"), await ToastWordFor("High CPU", null));
    }
}
