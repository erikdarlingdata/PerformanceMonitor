/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12970: Refresh asks before it drops unsaved expected states.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class DatabaseStateUnsavedEditsTests
{
    [Fact]
    public void Refresh_AsksFirst_CancelKeepsTheEdit_AndNoDropsIt()
    {
        var dir = DialogWalkTestHost.ScratchDir("OverridesUnsaved");
        try
        {
            var (asked, kept, dropped) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var count = 0;
                var answer = MessageBoxResult.Cancel;
                var window = new DatabaseStateOverridesWindow(new ServerManager(dir));
                window.AskUnsaved = () => { count++; return answer; };
                var row = new DatabaseStateOverridesWindow.EditRow { DatabaseName = "App", ExpectedState = "OFFLINE", OriginalExpected = "ONLINE" };
                window._rows = [row];
                window.StatesGrid.ItemsSource = window._rows;
                var refresh = (Button)window.FindName("RefreshButton");

                refresh.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                var afterCancel = row.ExpectedState;
                answer = MessageBoxResult.No;
                refresh.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                var afterNo = row.ExpectedState;
                window.Close();
                return (count, afterCancel, afterNo);
            }));

            Assert.Equal((2, "OFFLINE", "ONLINE"), (asked, kept, dropped));
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }
}
