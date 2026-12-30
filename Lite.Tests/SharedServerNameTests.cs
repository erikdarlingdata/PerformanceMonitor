/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14148: two servers with one display name are told apart by address in the history rows and the schedule window's title.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class SharedServerNameTests
{
    private const string Shared = "Sales Reporting";
    private const string AddressA = "sql-a.example.com";
    private const string AddressB = "sql-b.example.com";

    private static readonly Dictionary<int, (string, string)> Registered = new()
        { [1] = (Shared, AddressA), [2] = (Shared, AddressB), [3] = ("Billing", "sql-c.example.com") };

    private static DataGridTextColumn ServerColumn(DataGrid grid) => grid.Columns.OfType<DataGridTextColumn>().Single(c =>
        c.Header is StackPanel panel && panel.Children.OfType<TextBlock>().Any(t => t.Text == "Server"));

    /// <summary>The Server cell of each row in the grid, as a copy takes it.</summary>
    private static string[] Cells(DataGrid grid) =>
        grid.Items.Cast<object>().Select(row => ServerColumn(grid).OnCopyingCellClipboardContent(row)?.ToString() ?? "").ToArray();

    /// <summary>A column filter as the Server header's own button opens it.</summary>
    private static ColumnFilterState ServerFilter(DataGrid grid, string text) => new()
    {
        ColumnName = (string)((StackPanel)ServerColumn(grid).Header).Children.OfType<Button>().Single().Tag,
        Operator = FilterOperator.Contains,
        Value = text
    };

    [Fact]
    public void AlertRows_OfASharedName_CarryTheirAddress_AndAreFoundByIt()
    {
        StaTestThread.Run(() =>
        {
            static AlertHistoryRow Row(int id, string name) => new() { ServerId = id, ServerName = name, MetricName = "CPU" };
            var tab = new AlertsHistoryTab { RegisteredServers = () => Registered };
            tab.Initialize(null!, _ => null);
            /* Server 1 also has a row under another name, and server 4 is not in the server list. */
            List<AlertHistoryRow> rows = [Row(1, "old-name"), Row(1, Shared), Row(2, Shared), Row(3, "Billing"), Row(4, Shared)];

            tab.ShowAlerts(rows);

            Assert.Equal(["old-name", $"{Shared} ({AddressA})", $"{Shared} ({AddressB})", "Billing", Shared], Cells(tab.AlertsDataGrid));
            Assert.Equal(["old-name", Shared, Shared, "Billing", Shared], rows.Select(r => r.ServerName));

            tab.ApplyColumnFilter(ServerFilter(tab.AlertsDataGrid, AddressB));
            Assert.Equal([2], tab.AlertsDataGrid.Items.Cast<AlertHistoryRow>().Select(r => r.ServerId));
        });
    }

    [Fact]
    public void JobRows_OfASharedName_CarryTheirAddress_AndAreFoundByIt()
    {
        StaTestThread.Run(() =>
        {
            static JobHistoryRow Row(int id, string name) => new() { ServerId = id, ServerName = name, JobName = "Nightly" };
            var names = new Dictionary<int, string> { [1] = Shared, [2] = Shared, [3] = "Billing" };
            var tab = new JobHistoryTab { RegisteredServers = () => Registered, OfferedServers = () => names };
            tab.Initialize(null!, () => names);
            /* Server 2 has no run here, and its name still makes server 1's a shared one. */
            List<JobHistoryRow> rows = [Row(1, AddressA), Row(3, "sql-c.example.com"), Row(4, "removed.example.com")];

            tab.BindRows(rows, new Dictionary<int, ServerClock>());

            Assert.Equal([$"{Shared} ({AddressA})", "Billing", "removed.example.com"], Cells(tab.JobHistoryDataGrid));
            Assert.Equal([Shared, "Billing", "removed.example.com"], rows.Select(r => r.ServerName));

            tab.FilterPopup_FilterApplied(null, new FilterAppliedEventArgs { FilterState = ServerFilter(tab.JobHistoryDataGrid, AddressA) });
            Assert.Equal([1], tab.JobHistoryDataGrid.Items.Cast<JobHistoryRow>().Select(r => r.ServerId));
        });
    }

    [Fact]
    public void TheScheduleWindow_OfASharedName_NamesTheAddress()
    {
        var dir = DialogWalkTestHost.ScratchDir("SharedNames");
        try
        {
            var servers = new ServerManager(dir);
            servers.AddServer(new ServerConnection { ServerName = AddressA, DisplayName = Shared });
            servers.AddServer(new ServerConnection { ServerName = AddressB, DisplayName = Shared });
            servers.AddServer(new ServerConnection { ServerName = "sql-c.example.com", DisplayName = "Billing" });

            var titles = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() => servers.GetAllServers().ToDictionary(s => s.ServerName, s =>
            {
                var window = new CollectorScheduleEditorWindow(new ScheduleManager(dir), servers, s);
                var title = window.Title;
                window.Close();
                return title;
            })));

            Assert.Contains(AddressA, titles[AddressA], StringComparison.Ordinal);
            Assert.Contains(AddressB, titles[AddressB], StringComparison.Ordinal);
            Assert.EndsWith("Billing", titles["sql-c.example.com"], StringComparison.Ordinal);
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }
}
