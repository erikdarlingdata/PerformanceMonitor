/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#14148: a closed server box cuts a long name off, so its tooltip is the whole text of the picked server.</summary>
[Collection("application-theme")]
public sealed class ViewerServerBoxTooltipTests
{
    [Fact]
    public void AClosedServerBox_HasThePickedTextAsItsTooltip()
    {
        StaTestThread.Run(() =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            List<DarlingServer> servers =
            [
                new(1, "sql-a.example.com", "Sales Reporting", true, null),
                new(2, "sql-b.example.com", "Sales Reporting", true, null),
                new(3, "sql-c.example.com", "Billing", true, null),
            ];
            DarlingServer.NameApart(servers);

            var alerts = new AlertsHistoryTab();
            foreach (var server in servers)
            {
                alerts.ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = server.PickerName, Tag = "" });
            }

            var agentAlerts = new AgentAlertsTab();
            agentAlerts.ServerComboBox.ItemsSource = servers;
            var schedules = new CollectorScheduleEditorWindow(new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"), servers);
            try
            {
                schedules.PopulateScopeCombos();

                object?[] Tips(int pick)
                {
                    alerts.ServerFilterComboBox.SelectedIndex = pick + 1;
                    agentAlerts.ServerComboBox.SelectedIndex = pick;
                    schedules.CopyFromServerCombo.SelectedIndex = pick;
                    return [alerts.ServerFilterComboBox.ToolTip, agentAlerts.ServerComboBox.ToolTip, schedules.CopyFromServerCombo.ToolTip];
                }

                const string shared = "Sales Reporting (sql-b.example.com)";
                Assert.Equal([shared, shared, shared], Tips(1));
                Assert.Equal(["Billing", "Billing", "Billing"], Tips(2));
            }
            finally
            {
                schedules.Close();
            }
        });
    }
}
