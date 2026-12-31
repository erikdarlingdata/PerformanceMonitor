/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// A management window with nothing to list says so inside its grid, instead of showing a header row over empty space: Manage
/// Mute Rules with no rules, and Credential Profiles with no profiles. Each window is the real one, rendered with the theme. The
/// Manage Mute Rules message keeps to one line at the window's own size, so no word ends up alone on a line of its own.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class ManageWindowsEmptyStateTests
{
    [Fact]
    public void ManageMuteRules_WithNoRules_SaysSoInsideTheGrid()
    {
        var found = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var window = new ManageMuteRulesWindow(new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()));
            DialogWalkTestHost.Show(window);
            var texts = DialogWalkTestHost.VisibleTextStarting(window, "No mute rules").Select(t => t.Text).ToList();
            window.Close();
            return texts;
        }));

        Assert.Single(found);
    }

    /// <summary>#13493: the paused rule moves in a list sorted by status, and stays the selected one.</summary>
    [Fact]
    public async Task ManageMuteRules_PausingARule_InAListSortedByStatus_KeepsThatRuleSelected()
    {
        var service = new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>());
        await service.AddRuleAsync(new MuteRule { Id = "a", ServerName = "srv", MetricName = "High CPU" });
        await service.AddRuleAsync(new MuteRule { Id = "b", ServerName = "srv", MetricName = "Blocking Detected" });

        var (before, after, index) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var window = new ManageMuteRulesWindow(service);
            DialogWalkTestHost.Show(window);
            var grid = (DataGrid)window.FindName("RulesGrid");
            grid.Items.SortDescriptions.Add(new SortDescription(nameof(MuteRule.StatusDisplay), ListSortDirection.Ascending));
            grid.SelectedIndex = 0;
            var selected = ((MuteRule)grid.SelectedItem).Id;
            ((Button)window.FindName("ToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            var result = (selected, (grid.SelectedItem as MuteRule)?.Id, grid.SelectedIndex);
            window.Close();
            return result;
        }));

        Assert.Equal(before, after);
        Assert.Equal(1, index);
    }

    [Fact]
    public void ManageMuteRules_WithNoRules_KeepsItsMessageOnOneLine_AtTheWindowsOwnSize()
    {
        var (lines, needed, room) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var window = new ManageMuteRulesWindow(new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()));
            DialogWalkTestHost.Show(window);
            var message = DialogWalkTestHost.VisibleTextStarting(window, "No mute rules").Single();
            var result = WrappedLines(message);
            window.Close();
            return result;
        }));

        Assert.True(lines == 1, $"the empty-grid message wraps onto {lines} lines: it needs {needed:F0} px on one line and its grid gives {room:F0}");
    }

    /// <summary>How many lines a wrapped TextBlock took, with the width its text needs on one line and the width its parent gives it.</summary>
    private static (int Lines, double Needed, double Room) WrappedLines(TextBlock text)
    {
        var oneLine = new TextBlock { Text = text.Text, FontFamily = text.FontFamily, FontSize = text.FontSize, FontStyle = text.FontStyle, FontWeight = text.FontWeight, FontStretch = text.FontStretch };
        oneLine.Measure(new Size(double.PositiveInfinity, double.PositiveInfinity));
        var lines = (int)Math.Round(text.ActualHeight / oneLine.DesiredSize.Height);
        return (lines, oneLine.DesiredSize.Width, ((FrameworkElement)VisualTreeHelper.GetParent(text)).ActualWidth);
    }

    [Fact]
    public void CredentialProfiles_WithNoProfiles_SaysSoInsideTheGrid()
    {
        var dir = DialogWalkTestHost.ScratchDir("ProfilesEmpty");
        try
        {
            var found = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var window = new ManageCredentialProfilesDialog(new ProfileManager(new ServerManager(dir)));
                DialogWalkTestHost.Show(window);
                var texts = DialogWalkTestHost.VisibleTextStarting(window, "No credential profiles").Select(t => t.Text).ToList();
                window.Close();
                return texts;
            }));

            Assert.Single(found);
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }
}
