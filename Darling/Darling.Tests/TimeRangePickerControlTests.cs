/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Windows;
using System.Windows.Media;
using System.Windows.Threading;
using PerformanceMonitor.Ui;
using Xunit;

/* Darling.Tests only: a Darling file Lite.Tests compiles must be named in build.yml's Lite path filter. */
namespace Darling.Tests;

/// <summary>#5562: the shared WPF time range picker constructs, renders and raises its event on an STA thread.</summary>
public sealed class TimeRangePickerControlTests
{
    private static readonly TimeZoneInfo NewYork = TimeZoneInfo.FindSystemTimeZoneById("America/New_York");
    private static readonly DateTime Now = new(2026, 10, 8, 11, 1, 0, DateTimeKind.Unspecified);

    private static TimeRangePicker Build()
        => new() { ZoneProvider = () => NewYork, NowProvider = () => Now };

    /// <summary>Runs <paramref name="body"/> on the STA thread with <paramref name="culture"/> as its culture, and puts the thread's own culture back after.</summary>
    private static void RunIn(string culture, Action body) => StaTestThread.Run(() =>
    {
        var thread = Thread.CurrentThread;
        var held = thread.CurrentCulture;
        thread.CurrentCulture = CultureInfo.GetCultureInfo(culture);
        try
        {
            body();
        }
        finally
        {
            thread.CurrentCulture = held;
        }
    });

    [Fact]
    public void Constructs_WithTheShortPresetsAndTheCalendarPeriods()
    {
        RunIn("en-GB", () =>
        {
            var picker = Build();
            Assert.Equal(9, picker.RollingPanel.Children.Count);
            Assert.Equal(8, picker.PeriodPanel.Children.Count);
            Assert.Equal("4h", picker.Value.Id);
            Assert.Equal("Past 4 hours", picker.ButtonText.Text);
            Assert.Equal("08/10/2026 03:01 - 08/10/2026 07:01 (UTC-04:00)", picker.ResolvedText.Text);
            Assert.False(picker.IsPopupOpen);
        });
    }

    [Fact]
    public void Value_RendersWithoutRaisingTheEvent_AndSelectRaisesIt()
    {
        RunIn("en-GB", () =>
        {
            var picker = Build();
            var raised = 0;
            TimeRangeChangedEventArgs? last = null;
            picker.RangeChanged += (_, e) => { raised++; last = e; };

            picker.Value = TimeRangeSpec.ForPeriod(CalendarPeriod.WeekToDate);
            Assert.Equal(0, raised);
            Assert.Equal("Week to Date", picker.ButtonText.Text);
            Assert.Equal("05/10/2026 00:00 - 08/10/2026 07:01 (UTC-04:00)", picker.ResolvedText.Text);

            Assert.True(picker.Select(TimeRangePresets.Find("1w")!));
            Assert.Equal(1, raised);
            Assert.Equal("1w", last!.Spec.Id);
            Assert.Equal(TimeSpan.FromDays(7), last.Range.Span);
            Assert.Equal("1w", picker.Value.Id);
        });
    }

    [Fact]
    public void Select_RefusesARangeUnderTheMinimum_AndHoldsTheOldOne()
    {
        StaTestThread.Run(() =>
        {
            var picker = Build();
            picker.NowProvider = () => new DateTime(2026, 10, 8, 4, 2, 0, DateTimeKind.Unspecified);
            var raised = false;
            picker.RangeChanged += (_, _) => raised = true;

            Assert.False(picker.Select(TimeRangeSpec.Relative(TimeSpan.FromMinutes(4))));
            Assert.False(raised);
            Assert.Equal("4h", picker.Value.Id);

            /* A calendar period is exempt from the floor: Today at 00:02 is held, never replaced by another range. */
            Assert.True(picker.Select(TimeRangeSpec.ForPeriod(CalendarPeriod.Today)));
            Assert.True(raised);
            Assert.Equal("today", picker.Value.Id);
        });
    }

    [Fact]
    public void Resolve_FollowsTheZoneProvider()
    {
        RunIn("en-GB", () =>
        {
            var picker = Build();
            picker.Value = TimeRangeSpec.ForPeriod(CalendarPeriod.Yesterday);
            var eastern = picker.Resolve()!;
            picker.ZoneProvider = () => TimeZoneInfo.Utc;
            picker.Refresh();
            var utc = picker.Resolve()!;
            Assert.NotEqual(eastern.StartUtc, utc.StartUtc);
            Assert.Equal("07/10/2026 00:00 - 08/10/2026 00:00 (UTC+00:00)", picker.ResolvedText.Text);
        });
    }

    [Fact]
    public void Notes_ShowTheDataStartAndTheCollectorInterval()
    {
        RunIn("en-GB", () =>
        {
            var picker = Build();
            picker.Value = TimeRangePresets.Find("1w")!;
            Assert.Equal(Visibility.Collapsed, picker.NoteText.Visibility);

            picker.DataStartUtc = new DateTime(2026, 10, 3, 18, 0, 0);
            Assert.Equal(Visibility.Visible, picker.NoteText.Visibility);
            Assert.Equal("Data starts 03/10/2026 14:00", picker.NoteText.Text);

            picker.Value = TimeRangePresets.Find("5m")!;
            picker.DataStartUtc = null;
            picker.SampleInterval = TimeSpan.FromMinutes(5);
            Assert.Equal("Data here is collected every 5 minutes.", picker.NoteText.Text);

            picker.SampleInterval = TimeSpan.FromMinutes(1);
            Assert.Equal(Visibility.Collapsed, picker.NoteText.Visibility);
        });
    }

    [Fact]
    public void Compact_HidesTheDetailBesideTheButton_AndKeepsItInTheTooltip()
    {
        StaTestThread.Run(() =>
        {
            var picker = Build();
            picker.Compact = true;
            Assert.Equal(Visibility.Collapsed, picker.DetailPanel.Visibility);
            Assert.Contains("(UTC-04:00)", (string)picker.PickerButton.ToolTip, StringComparison.Ordinal);
            picker.Compact = false;
            Assert.Equal(Visibility.Visible, picker.DetailPanel.Visibility);
        });
    }

    [Fact]
    public void TypingARange_PreviewsItBeforeApply_AndAnErrorDisablesApply()
    {
        RunIn("en-GB", () =>
        {
            var picker = Build();
            picker.InputBox.Text = "last month";
            Assert.True(picker.ApplyButton.IsEnabled);
            Assert.Equal("30d  01/09/2026 00:00 - 01/10/2026 00:00 (UTC-04:00)", picker.EchoText.Text);

            picker.InputBox.Text = "3m";
            Assert.False(picker.ApplyButton.IsEnabled);
            Assert.Contains("5 minutes", picker.EchoText.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ShownTimes_FollowTheMachineCulture_InEveryPlaceThePickerWritesThem()
    {
        /* #10559: a German machine reads day first on the 24-hour clock: the range beside the button, its tooltip, the
           "since" button, the data start note and the typed preview. */
        RunIn("de-DE", () =>
        {
            var picker = Build();
            picker.Value = TimeRangeSpec.ForPeriod(CalendarPeriod.WeekToDate);
            Assert.Equal("05.10.2026 00:00 - 08.10.2026 07:01 (UTC-04:00)", picker.ResolvedText.Text);
            Assert.Equal("3d  05.10.2026 00:00 - 08.10.2026 07:01 (UTC-04:00)", (string)picker.PickerButton.ToolTip);

            Assert.True(picker.Select(TimeRangeSpec.SinceInstant(new DateTime(2026, 10, 1, 16, 30, 0))));
            Assert.Equal("Since 01.10.2026 12:30", picker.ButtonText.Text);

            picker.Value = TimeRangePresets.Find("1w")!;
            picker.DataStartUtc = new DateTime(2026, 10, 3, 18, 0, 0);
            Assert.Equal("Data starts 03.10.2026 14:00", picker.NoteText.Text);

            picker.DataStartUtc = null;
            picker.InputBox.Text = "last month";
            Assert.Equal("30d  01.09.2026 00:00 - 01.10.2026 00:00 (UTC-04:00)", picker.EchoText.Text);
        });
    }

    [Fact]
    public void OpeningThePopup_ThemesTheCalendarFromTheHostBrushes_AndAPickedRangeFillsTheTextBox()
    {
        /* On a German machine too: the text box is read back by the parser, so a picked day keeps the parser's English month
           form while the preview below it follows the machine's culture (#10559). */
        RunIn("de-DE", () =>
        {
            var dark = new SolidColorBrush(Color.FromRgb(0x11, 0x12, 0x17));
            var light = new SolidColorBrush(Color.FromRgb(0xE4, 0xE6, 0xEB));
            var picker = Build();
            picker.Resources["BackgroundBrush"] = dark;
            picker.Resources["ForegroundBrush"] = light;
            var window = new Window { Content = picker, Width = 300, Height = 200, ShowActivated = false, WindowStyle = WindowStyle.None, ShowInTaskbar = false, Left = -4000, Top = -4000 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                picker.PickerPopup.IsOpen = true;
                // Let the Opened handler and its Loaded-priority theming pass run.
                window.Dispatcher.Invoke(() => { }, DispatcherPriority.ApplicationIdle);

                Assert.Same(dark, picker.PickCalendar.Background);
                Assert.Same(light, picker.PickCalendar.Foreground);
                Assert.Equal("Examples:", picker.EchoText.Text.Substring(0, 9));
                Assert.NotEmpty(picker.PeriodPanel.Children);

                picker.PickCalendar.SelectedDates.AddRange(new DateTime(2026, 10, 1), new DateTime(2026, 10, 3));
                Assert.Equal("Oct 1 - Oct 3", picker.InputBox.Text);
                Assert.True(picker.ApplyButton.IsEnabled);
                Assert.Equal("3d  01.10.2026 00:00 - 04.10.2026 00:00 (UTC-04:00)", picker.EchoText.Text);

                TimeRangeChangedEventArgs? picked = null;
                picker.RangeChanged += (_, e) => picked = e;
                picker.ApplyButton.RaiseEvent(new RoutedEventArgs(System.Windows.Controls.Primitives.ButtonBase.ClickEvent));
                Assert.NotNull(picked);
                Assert.Equal(TimeRangeKind.Fixed, picked!.Spec.Kind);
                Assert.Equal(new DateTime(2026, 10, 1, 4, 0, 0), picked.Range.StartUtc);
                Assert.Equal(new DateTime(2026, 10, 4, 4, 0, 0), picked.Range.EndUtc);
                Assert.False(picker.IsPopupOpen);
            }
            finally
            {
                window.Close();
            }
        });
    }
}
