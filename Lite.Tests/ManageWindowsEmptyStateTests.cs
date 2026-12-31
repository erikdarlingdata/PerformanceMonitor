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
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Models;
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
            var window = new ManageMuteRulesWindow(new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()), () => SharedServerNames.None);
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
            var window = new ManageMuteRulesWindow(service, () => SharedServerNames.None);
            DialogWalkTestHost.Show(window);
            var grid = (DataGrid)window.FindName("RulesGrid");
            grid.Items.SortDescriptions.Add(new SortDescription(nameof(MuteRuleRow.StatusDisplay), ListSortDirection.Ascending));
            grid.SelectedIndex = 0;
            var selected = ((MuteRuleRow)grid.SelectedItem).Rule.Id;
            ((Button)window.FindName("ToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            var result = (selected, (grid.SelectedItem as MuteRuleRow)?.Rule.Id, grid.SelectedIndex);
            window.Close();
            return result;
        }));

        Assert.Equal(before, after);
        Assert.Equal(1, index);
    }

    /// <summary>#14276: a rule for one server shows that server's address when another server has its name.</summary>
    [Fact]
    public async Task ManageMuteRules_ShowsTheAddressOfASharedName_OnlyOnARuleForOneServer()
    {
        var sales = new ServerConnection { DisplayName = "Sales Reporting", ServerName = "sql-a.example.com" };
        var twin = new ServerConnection { DisplayName = "Sales Reporting", ServerName = "sql-b.example.com" };
        var service = new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>());
        Task<bool> Add(string id, int? serverId) =>
            service.AddRuleAsync(new MuteRule { Id = id, Reason = id, ServerId = serverId, ServerName = "Sales Reporting", MetricName = "High CPU" });
        await Add("one", RemoteCollectorService.GetServerId(sales));
        await Add("other", RemoteCollectorService.GetServerId(twin));
        await Add("both", null);
        await Add("gone", 99);

        var (servers, matches) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var window = new ManageMuteRulesWindow(service, () => ServerConnection.SharedNames([sales, twin], s => s.DisplayNameWithIntent));
            DialogWalkTestHost.Show(window);
            var grid = (DataGrid)window.FindName("RulesGrid");
            grid.UpdateLayout();
            string Cell(object row, string header) => ((TextBlock)grid.Columns.Single(c => (string)c.Header == header).GetCellContent(row)).Text;
            var rows = grid.Items.Cast<object>().ToList();
            var result = (rows.ToDictionary(r => Cell(r, "Reason"), r => Cell(r, "Server")), rows.ToDictionary(r => Cell(r, "Reason"), r => Cell(r, "Matches")));
            window.Close();
            return result;
        }));

        Assert.Equal("Sales Reporting (sql-a.example.com)", servers["one"]);
        Assert.Equal("Sales Reporting (sql-b.example.com)", servers["other"]);
        Assert.Equal("Sales Reporting", servers["both"]);
        Assert.Equal("Sales Reporting", servers["gone"]);
        Assert.Contains("sql-b.example.com", matches["other"], StringComparison.Ordinal);
        Assert.DoesNotContain("sql-", matches["both"], StringComparison.Ordinal);
    }

    [Fact]
    public void ManageMuteRules_WithNoRules_KeepsItsMessageOnOneLine_AtTheWindowsOwnSize()
    {
        var (lines, needed, room) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var window = new ManageMuteRulesWindow(new MuteRuleService(new AlertWebhookCancelTests.NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()), () => SharedServerNames.None);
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
