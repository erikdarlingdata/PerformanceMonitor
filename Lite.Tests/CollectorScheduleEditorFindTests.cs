/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12805: Lite's Collector Schedules window has the Viewer's Find box, "Disabled only", "Reset to Defaults" and "Apply Default to
/// All Servers". The filter narrows the grid's view only, so a hidden row keeps its edit.
/// </summary>
[Collection("application-theme")]
public sealed class CollectorScheduleEditorFindTests : IDisposable
{
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "lite-schedule-find-" + Guid.NewGuid().ToString("N"));

    public CollectorScheduleEditorFindTests() => Directory.CreateDirectory(_configDir);

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); }
        catch (IOException) { }
    }

    [Fact]
    public void Find_hides_rows_in_the_view_only_and_the_two_reset_buttons_ask_first() =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var manager = new ScheduleManager(_configDir);
            manager.SetScheduleForServer("other", ScheduleManager.GetDefaultSchedules());
            var window = new CollectorScheduleEditorWindow(manager, new ServerManager(_configDir));
            try
            {
                List<CollectorSchedule> Editing() => Assert.IsType<List<CollectorSchedule>>(window.ScheduleGrid.ItemsSource);
                List<CollectorSchedule> Shown() => window.ScheduleGrid.Items.Cast<CollectorSchedule>().ToList();
                void Press(Button button) => button.RaiseEvent(new RoutedEventArgs(Button.ClickEvent));

                var total = Editing().Count;
                var hidden = Editing().First(s => s.Name == "wait_stats");
                hidden.FrequencyMinutes = 7;

                window.FilterBox.Text = "query_store";
                Assert.InRange(Shown().Count, 1, total - 1);
                Assert.Equal(total, Editing().Count);
                Assert.Equal(7, Editing().First(s => s.Name == "wait_stats").FrequencyMinutes);

                window.DisabledOnlyCheckBox.IsChecked = true;
                Assert.All(Shown(), s => Assert.False(s.Enabled));

                window.DisabledOnlyCheckBox.IsChecked = false;

                var answer = MessageBoxResult.No;
                window.AskYesNo = (_, _, _) => answer;
                Press(window.ResetDefaultsButton);
                Press(window.ApplyDefaultToAllButton);
                Assert.Equal(7, Editing().First(s => s.Name == "wait_stats").FrequencyMinutes);
                Assert.True(manager.HasServerOverride("other"));

                answer = MessageBoxResult.Yes;
                Press(window.ResetDefaultsButton);
                Assert.Equal(1, Editing().First(s => s.Name == "wait_stats").FrequencyMinutes);
                Assert.InRange(Shown().Count, 1, total - 1);   /* the new list is filtered again, by its own rows */

                Press(window.ApplyDefaultToAllButton);
                Assert.False(manager.HasServerOverride("other"));
                Assert.False(new ScheduleManager(_configDir).HasServerOverride("other"));
            }
            finally
            {
                window.Close();
            }

            return true;
        }));
}
