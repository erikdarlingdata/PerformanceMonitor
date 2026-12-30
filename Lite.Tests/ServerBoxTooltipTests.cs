/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Windows.Controls;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14148: a closed server box cuts a long name off, so its tooltip is the whole text of the picked server.</summary>
[Collection("application-theme")]
public sealed class ServerBoxTooltipTests : IDisposable
{
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "lite-box-tooltip-" + Guid.NewGuid().ToString("N"));

    public ServerBoxTooltipTests() => Directory.CreateDirectory(_configDir);

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); }
        catch (IOException) { }
    }

    [Fact]
    public void AClosedServerBox_HasThePickedTextAsItsTooltip() =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var manager = new ServerManager(_configDir);
            manager.AddServer(new ServerConnection { ServerName = "sql-a.example.com", DisplayName = "Sales Reporting" });
            manager.AddServer(new ServerConnection { ServerName = "sql-b.example.com", DisplayName = "Sales Reporting" });
            manager.AddServer(new ServerConnection { ServerName = "sql-c.example.com", DisplayName = "Billing" });
            var servers = manager.GetAllServers();

            var alerts = new AlertsHistoryTab();
            foreach (var server in servers)
            {
                alerts.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = server.PickerName, Tag = "" });
            }

            var recommendations = new RecommendationsTab();
            recommendations.ServerSelector.ItemsSource = servers;
            var schedules = new CollectorScheduleEditorWindow(new ScheduleManager(_configDir), manager,
                new ServerConnection { ServerName = "other", DisplayName = "Other" });
            try
            {
                object?[] Tips(string address)
                {
                    var pick = servers.FindIndex(s => s.ServerName == address);
                    alerts.ServerFilterComboBox.SelectedIndex = pick + 1;
                    recommendations.ServerSelector.SelectedIndex = pick;
                    schedules.CopyFromServerCombo.SelectedItem = schedules.CopyFromServerCombo.Items.Cast<ServerConnection>().Single(s => s.ServerName == address);
                    return [alerts.ServerFilterComboBox.ToolTip, recommendations.ServerSelector.ToolTip, schedules.CopyFromServerCombo.ToolTip];
                }

                const string shared = "Sales Reporting (sql-b.example.com)";
                Assert.Equal([shared, shared, shared], Tips("sql-b.example.com"));
                Assert.Equal(["Billing", "Billing", "Billing"], Tips("sql-c.example.com"));
            }
            finally
            {
                schedules.Close();
            }

            return 0;
        }));
}
