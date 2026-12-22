/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Tests;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace Lite.Tests;

/// <summary>#5750: the route edit dialog never puts a saved webhook address or key back in a box. A box holds the keep mask.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class NotificationRouteEditDialogSecretTests
{
    [Fact]
    public void EditingARoute_PutsOnlyTheMaskInEachSavedDestinationBox()
    {
        var route = new NotificationRoute(1, "High CPU", "https://teams.invalid/hook", "https://slack.invalid/hook",
            "https://generic.invalid/in", "pagerduty-key", "", true);

        var boxes = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = new NotificationRouteEditDialog([], _ => Task.FromResult(true), route);
            var read = new[] { "TeamsUrlBox", "SlackUrlBox", "GenericUrlBox", "PagerDutyKeyBox" };
            var values = System.Array.ConvertAll(read, name => ((System.Windows.Controls.PasswordBox)dialog.FindName(name)).Password);
            dialog.Close();
            return values;
        }));

        Assert.All(boxes, value => Assert.Equal(NotificationRouteUi.KeepMask, value));
    }
}
