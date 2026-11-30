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
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10092: severity was shown by colour alone. A critical and a warning toast used the same glyph, and the Alerts grid told the
/// two rows apart by tint. The toast now says the severity in words ahead of its title and names its glyph for a screen reader,
/// and a grid row says it in a sortable, filterable column (an archived row says so there too).
/// </summary>
public sealed class LiteSeverityWordsTests
{
    private static (string Title, string GlyphName) StyledToast(ToastSeverity severity) => StaTestThread.Run(() =>
    {
        var card = new StyledBalloon("Deadlocks Detected", "message", severity);
        return (((TextBlock)card.FindName("TitleText")).Text, AutomationProperties.GetName((TextBlock)card.FindName("SeverityIcon")));
    });

    private static (string Title, string GlyphName) SnoozeToast(BalloonIcon icon) => StaTestThread.Run(() =>
    {
        var card = new SnoozeBalloon("Deadlocks Detected", "message", icon, "a server", "deadlocks", null!, () => { });
        return (((TextBlock)card.FindName("TitleText")).Text, AutomationProperties.GetName((TextBlock)card.FindName("SeverityIcon")));
    });

    [Fact]
    public void ACriticalAndAWarningStyledToast_SayDifferentSeverities()
    {
        var critical = StyledToast(ToastSeverity.Error);
        var warning = StyledToast(ToastSeverity.Warning);

        Assert.Equal(("Critical: Deadlocks Detected", "Critical"), critical);
        Assert.Equal(("Warning: Deadlocks Detected", "Warning"), warning);
    }

    [Fact]
    public void ACriticalAndAWarningSnoozeToast_SayDifferentSeverities()
    {
        var critical = SnoozeToast(BalloonIcon.Error);
        var warning = SnoozeToast(BalloonIcon.Warning);

        Assert.Equal(("Critical: Deadlocks Detected", "Critical"), critical);
        Assert.Equal(("Warning: Deadlocks Detected", "Warning"), warning);
    }

    [Fact]
    public void AResolvedToast_KeepsItsTitle_AndNamesItsGlyph()
    {
        Assert.Equal(("Deadlocks Detected", "Resolved"), StyledToast(ToastSeverity.Success));
    }

    private static AlertHistoryRow Row(string metric, AlertSeverityLevel? level, string source = "live") => new()
    {
        AlertTime = new DateTime(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc),
        MetricName = metric,
        Source = source,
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
        /* The column is sortable and filterable, so a sort reads it about n log n times: a second read must not parse the
           context again. A context swapped in after the first read is invisible to a row that kept its word, while the
           archived suffix still follows Source. */
        var row = Row("Deadlocks Detected", AlertSeverityLevel.Critical);
        Assert.Equal("Critical", row.SeverityDisplay);

        row.ContextJson = AlertContextSerializer.Serialize(new AlertContext { SeverityOverride = AlertSeverityLevel.Warning });
        row.Source = "archive";

        Assert.Equal("Critical, archived", row.SeverityDisplay);
    }

    [Fact]
    public void TheGridsEnterHandler_OpensTheRowsDetails_AndHandlesTheKey_OnlyForEnterOnARow()
    {
        var (enterOnRow, spaceOnRow, enterOnHeader) = StaTestThread.Run(() =>
        {
            var tab = new AlertsHistoryTab();
            var grid = (DataGrid)tab.FindName("AlertsDataGrid");
            var opened = new System.Collections.Generic.List<AlertHistoryRow>();
            tab.DetailOpener = opened.Add;
            var item = Row("Poison Wait", AlertSeverityLevel.Warning);
            var row = new DataGridRow { DataContext = item };
            using var source = new System.Windows.Interop.HwndSource(new System.Windows.Interop.HwndSourceParameters("enter-test"));

            (bool Handled, bool Opened) Press(System.Windows.Input.Key key, object target)
            {
                opened.Clear();
                var e = new System.Windows.Input.KeyEventArgs(System.Windows.Input.Keyboard.PrimaryDevice, source, 0, key)
                {
                    RoutedEvent = System.Windows.Input.Keyboard.PreviewKeyDownEvent, Source = target,
                };
                grid.RaiseEvent(e);
                return (e.Handled, opened.Count == 1 && ReferenceEquals(opened[0], item));
            }

            return (
                Press(System.Windows.Input.Key.Enter, row),
                Press(System.Windows.Input.Key.Space, row),
                Press(System.Windows.Input.Key.Enter, new System.Windows.Controls.Primitives.DataGridColumnHeader()));
        });

        Assert.Equal((true, true), enterOnRow);
        Assert.Equal((false, false), spaceOnRow);
        Assert.Equal((false, false), enterOnHeader);
    }

    [Fact]
    public void AnArchivedRow_SaysSoInTheSeverityColumn()
    {
        Assert.Equal("Warning, archived", Row("Deadlocks Detected", AlertSeverityLevel.Warning, source: "archive").SeverityDisplay);
        Assert.Equal("Critical, archived", Row("Deadlocks Detected", AlertSeverityLevel.Critical, source: "archive").SeverityDisplay);
    }
}
