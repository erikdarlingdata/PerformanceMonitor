/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Input;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10092: severity was shown by colour alone, and Enter did nothing on an alert row. The toast says the severity in words ahead
/// of its title and names its glyph for a screen reader, a grid row says it in a sortable, filterable column, and Enter on a row
/// is the same open as a double-click on it. The Enter rule is shared with Lite's grid.
/// </summary>
public sealed class ViewerSeverityWordsTests
{
    private static (string Title, string GlyphName) StyledToast(ToastSeverity severity) => StaTestThread.Run(() =>
    {
        var card = new StyledBalloon("Deadlocks Detected", "message", severity);
        return (((TextBlock)card.FindName("TitleText")).Text, AutomationProperties.GetName((TextBlock)card.FindName("SeverityIcon")));
    });

    private static (string Title, string GlyphName) SnoozeToast(BalloonIcon icon) => StaTestThread.Run(() =>
    {
        var card = new SnoozeBalloon("Deadlocks Detected", "message", icon, _ => System.Threading.Tasks.Task.CompletedTask, () => { });
        return (((TextBlock)card.FindName("TitleText")).Text, AutomationProperties.GetName((TextBlock)card.FindName("SeverityIcon")));
    });

    [Fact]
    public void ACriticalAndAWarningStyledToast_SayDifferentSeverities()
    {
        Assert.Equal(("Critical: Deadlocks Detected", "Critical"), StyledToast(ToastSeverity.Error));
        Assert.Equal(("Warning: Deadlocks Detected", "Warning"), StyledToast(ToastSeverity.Warning));
    }

    [Fact]
    public void ACriticalAndAWarningSnoozeToast_SayDifferentSeverities()
    {
        Assert.Equal(("Critical: Deadlocks Detected", "Critical"), SnoozeToast(BalloonIcon.Error));
        Assert.Equal(("Warning: Deadlocks Detected", "Warning"), SnoozeToast(BalloonIcon.Warning));
    }

    [Fact]
    public void AResolvedToast_KeepsItsTitle_AndNamesItsGlyph()
    {
        Assert.Equal(("Deadlocks Detected", "Resolved"), StyledToast(ToastSeverity.Success));
    }

    private static ViewerAlertRow Row(string metric, AlertSeverityLevel? level) => new()
    {
        AlertTime = new DateTime(2026, 11, 30, 12, 0, 0),
        MetricName = metric,
        CurrentValue = 1,
        ThresholdValue = 1,
        AlertSent = true,
        NotificationType = "webhook",
        Muted = false,
        ContextJson = level is null ? null : AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = level }),
    };

    [Fact]
    public void TheSeverityColumn_SaysTheTierTheRowFiredAt()
    {
        Assert.Equal("Critical", Row("Deadlocks Detected", AlertSeverityLevel.Critical).SeverityDisplay);
        Assert.Equal("Warning", Row("Deadlocks Detected", AlertSeverityLevel.Warning).SeverityDisplay);
        Assert.Equal("Resolved", Row("CPU Resolved", null).SeverityDisplay);
    }

    [Fact]
    public void TheSeverityWord_IsReadOffTheContextOnce_HoweverOftenTheGridReadsIt()
    {
        /* The column is sortable and filterable, so a sort reads it about n log n times: a later read must not parse the
           context again. The row is init-only, so the parse shows as allocation: reading the context allocates, and a
           row that kept its word allocates nothing on the reads after the first. */
        var row = Row("Deadlocks Detected", AlertSeverityLevel.Critical);
        Assert.Equal("Critical", row.SeverityDisplay);

        var wrong = 0;
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 100; i++)
        {
            if (row.SeverityDisplay != "Critical")
            {
                wrong++;
            }
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0, wrong);
        Assert.Equal(0, allocated);
    }

    [Fact]
    public void Enter_OpensTheRowItIsOn_AndNothingElse()
    {
        var (onRow, otherKey, onHeader, onFilterBox, onNothing) = StaTestThread.Run(() =>
        {
            var row = new DataGridRow { DataContext = "an alert" };
            /* The row's own data is read on this thread: a WPF element cannot be touched from the test's thread. */
            return (
                DataGridRowHit.RowToOpenOnEnter(Key.Enter, row)?.DataContext,
                DataGridRowHit.RowToOpenOnEnter(Key.Space, row) is null,
                DataGridRowHit.RowToOpenOnEnter(Key.Enter, new System.Windows.Controls.Primitives.DataGridColumnHeader()) is null,
                DataGridRowHit.RowToOpenOnEnter(Key.Enter, new TextBox()) is null,
                DataGridRowHit.RowToOpenOnEnter(Key.Enter, null) is null);
        });

        Assert.Equal("an alert", onRow);
        Assert.True(otherKey, "only Enter opens a row");
        Assert.True(onHeader, "Enter on a column header keeps its own meaning");
        Assert.True(onFilterBox, "Enter in a filter box is not a row open");
        Assert.True(onNothing);
    }

    [Fact]
    public void TheGridsEnterHandler_OpensTheRowsDetails_AndHandlesTheKey_OnlyForEnterOnARow()
    {
        var (enterOnRow, spaceOnRow, enterOnHeader) = StaTestThread.Run(() =>
        {
            var tab = new AlertsHistoryTab();
            var grid = (DataGrid)tab.FindName("AlertsDataGrid");
            var opened = new System.Collections.Generic.List<ViewerAlertRow>();
            tab.DetailOpener = opened.Add;
            var item = new ViewerAlertRow
            {
                AlertTime = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc), MetricName = "Poison Wait", CurrentValue = 1,
                ThresholdValue = 1, AlertSent = true, NotificationType = "tray", Muted = false,
            };
            var row = new DataGridRow { DataContext = item };
            using var source = new System.Windows.Interop.HwndSource(new System.Windows.Interop.HwndSourceParameters("enter-test"));

            (bool Handled, bool Opened) Press(Key key, object target)
            {
                opened.Clear();
                var e = new KeyEventArgs(Keyboard.PrimaryDevice, source, 0, key) { RoutedEvent = Keyboard.PreviewKeyDownEvent, Source = target };
                grid.RaiseEvent(e);
                return (e.Handled, opened.Count == 1 && ReferenceEquals(opened[0], item));
            }

            return (Press(Key.Enter, row), Press(Key.Space, row), Press(Key.Enter, new System.Windows.Controls.Primitives.DataGridColumnHeader()));
        });

        Assert.Equal((true, true), enterOnRow);
        Assert.Equal((false, false), spaceOnRow);
        Assert.Equal((false, false), enterOnHeader);
    }
}
