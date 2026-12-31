/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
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

    /// <summary>#13503: the window stays open while its save runs, so the answer is read.</summary>
    [Fact]
    public void ClosingDuringTheSave_WaitsForItsAnswer()
    {
        var route = new NotificationRoute(1, "High CPU", "", "", "", "", "dba@example.invalid", true);

        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var save = new TaskCompletionSource<bool>();
            var dialog = new NotificationRouteEditDialog([], _ => save.Task, route);
            var closed = false;
            dialog.Closed += (_, _) => closed = true;
            StaTestThread.ShowOffScreen(dialog);

            dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            dialog.Close();
            Assert.False(closed);

            save.SetResult(false);
            dialog.Dispatcher.Invoke(() => { }, DispatcherPriority.ApplicationIdle);
            Assert.Equal((false, Visibility.Visible), (closed, dialog.ErrorText.Visibility));

            dialog.Close();
            Assert.True(closed);
            return true;
        }));
    }
}
