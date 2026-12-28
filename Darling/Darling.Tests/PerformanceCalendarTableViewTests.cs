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
using System.Windows.Media;
using PerformanceMonitor.Common;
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

    /// <summary>#13901: an empty string is a hover text too, and opens an empty box.</summary>
    [Fact]
    public void ADayOutsideTheMonth_HasNoHoverText()
    {
        StaTestThread.Run(() =>
        {
            var calendar = new PerformanceCalendar { DisplayMonth = new DateTime(2026, 8, 1), Days = [] };
            calendar.Measure(new Size(900, 700));
            calendar.Arrange(new Rect(0, 0, 900, 700));
            calendar.UpdateLayout();

            var items = (ItemsControl)calendar.FindName("DayCells");
            var hovers = items.Items.Cast<PerformanceCalendarCell>().ToLookup(cell => cell.IsInDisplayMonth, cell =>
            {
                var presenter = (ContentPresenter)items.ItemContainerGenerator.ContainerFromItem(cell);
                presenter.ApplyTemplate();
                return ((Border)VisualTreeHelper.GetChild(presenter, 0)).ToolTip;
            });

            Assert.NotEmpty(hovers[false]);
            Assert.All(hovers[false], Assert.Null);
            Assert.All(hovers[true], hover => Assert.Equal("No data collected.", hover));
            return true;
        });
    }

    /// <summary>#13806: both months fail, and the second hands over the same empty list as the first.</summary>
    [Fact]
    public void ASecondFailedMonth_SaysSoInTheTableToo()
    {
        StaTestThread.Run(() =>
        {
            var calendar = new PerformanceCalendar
            {
                DisplayMonth = new DateTime(2026, 8, 1),
                Days = new[] { new PerformanceCalendarDay { Date = new DateTime(2026, 8, 3) } },
            };
            calendar.MonthChanged += (_, _) =>
            {
                Assert.Null(calendar.ReadFailure); // the month before does not speak for this one
                calendar.IsLoading = true;
                calendar.Days = [];
                calendar.ReadFailure = "no answer";
                calendar.IsLoading = false;
            };
            var cell = (Grid)((DataGrid)calendar.FindName("DayTable")).Parent;
            void Press(string name) => ((Button)calendar.FindName(name)).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            string[] Shown() => [.. cell.Children.OfType<TextBlock>().Where(t => t.Visibility == Visibility.Visible).Select(t => t.Text)];

            Press("TableButton");
            Press("PrevMonthButton");
            Assert.Contains("no answer", Shown());
            Press("PrevMonthButton");
            Assert.Contains("no answer", Shown());
            return true;
        });
    }

    [Fact]
    public void ADayWhoseDataWasDeleted_CopiesNoZeros_AndSaysWhy()
    {
        StaTestThread.Run(() =>
        {
            var calendar = new PerformanceCalendar
            {
                DisplayMonth = new DateTime(2026, 8, 1),
                Days = new[]
                {
                    new PerformanceCalendarDay
                    {
                        Date = new DateTime(2026, 8, 3), Purged = true, ShortDataNote = "gone",
                        Signals = new DailyHealthSignals { AlertCount = 2 },
                    },
                    new PerformanceCalendarDay
                    {
                        Date = new DateTime(2026, 8, 4), PastHorizon = true, ShortDataNote = "partly gone",
                        Signals = new DailyHealthSignals { BlockingEvents = 3 },
                    },
                    new PerformanceCalendarDay { Date = new DateTime(2026, 8, 5), UniqueQueries = 0 },
                },
            };
            var table = (DataGrid)calendar.FindName("DayTable");
            ((Button)calendar.FindName("TableButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

            var csv = DataGridExport.BuildCsv(table, ",").Split(Environment.NewLine, StringSplitOptions.RemoveEmptyEntries)
                .Select(line => line.Split(',')).ToList();
            string Of(string date, string header) => csv.Single(line => line[0] == date)[Array.IndexOf(csv[0], header)];
            string[] counts = ["Total wait (s)", "Queries stored", "Blocking", "Peak block (ms)", "Deadlocks", "High CPU", "Mem pressure", "Collection errors"];

            Assert.All(counts, header => Assert.Equal("", Of("2026-08-03", header)));
            Assert.Equal("2", Of("2026-08-03", "Alerts"));
            Assert.Equal("gone", Of("2026-08-03", "Note"));
            Assert.Equal("3", Of("2026-08-04", "Blocking"));
            Assert.Equal("", Of("2026-08-04", "Deadlocks"));
            Assert.Equal("partly gone", Of("2026-08-04", "Note"));
            Assert.Equal("0", Of("2026-08-05", "Deadlocks"));
            Assert.Equal("", Of("2026-08-05", "Note"));
            return true;
        });
    }
}
