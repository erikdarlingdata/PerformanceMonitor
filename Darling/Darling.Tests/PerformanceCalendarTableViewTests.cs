/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the month calendar's "Show as table" view.</summary>
public sealed class PerformanceCalendarTableViewTests
{
    [Fact]
    public void ShowAsTable_ListsCollectedDaysNewestFirst_AndGoesBackToTheCalendar()
    {
        StaTestThread.Run(() =>
        {
            var calendar = new PerformanceCalendar
            {
                DisplayMonth = new DateTime(2026, 8, 1),
                Days = new[]
                {
                    new PerformanceCalendarDay { Date = new DateTime(2026, 8, 3), UniqueQueries = 0 },
                    new PerformanceCalendarDay { Date = new DateTime(2026, 8, 9), UniqueQueries = null },
                    new PerformanceCalendarDay { Date = new DateTime(2026, 7, 31), UniqueQueries = 5 },
                },
            };
            var button = (Button)calendar.FindName("TableButton");
            var table = (DataGrid)calendar.FindName("DayTable");
            var cells = (ItemsControl)calendar.FindName("DayCells");
            void Press() => button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

            Press();
            var rows = table.Items.Cast<PerformanceCalendarTableRow>().ToList();
            Assert.Equal(new[] { "2026-08-09", "2026-08-03" }, rows.Select(r => r.DateText));
            Assert.Equal(new[] { "not materialized", "0" }, rows.Select(r => r.QueriesStoredText));
            Assert.Equal(Visibility.Visible, table.Visibility);
            Assert.Equal(Visibility.Collapsed, cells.Visibility);
            Assert.Equal("Show as calendar", button.Content);

            /* The table takes the view height and scrolls itself. */
            calendar.Measure(new Size(900, 300));
            calendar.Arrange(new Rect(0, 0, 900, 300));
            calendar.UpdateLayout();
            var scroll = (ScrollViewer)calendar.FindName("CalendarScroll");
            Assert.True(scroll.ExtentHeight <= 300.5 && table.ActualHeight > 100, $"extent {scroll.ExtentHeight}, table {table.ActualHeight}");

            Press();
            Assert.Equal(Visibility.Collapsed, table.Visibility);
            Assert.Equal(Visibility.Visible, cells.Visibility);
            return true;
        });
    }
}
