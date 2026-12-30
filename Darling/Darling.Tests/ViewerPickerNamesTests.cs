/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows.Controls;
using System.Windows.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#14110: the Viewer's server pickers tell two servers with one display name apart.</summary>
public sealed class ViewerPickerNamesTests
{
    [Fact]
    public void AServerList_NamesTwoServersApart_AndKeepsTheDisplayName()
    {
        List<DarlingServer> servers =
        [
            new(1, "host-a", "Prod", true, 16), new(2, "host-b", "Prod", true, null, engineKind: "postgres"), new(3, "host-c", "Test", true, 16),
        ];

        DarlingServer.NameApart(servers);

        Assert.Equal(["Prod (host-a)", "Prod (host-b)", "Test"], servers.Select(s => s.ToString()));
        Assert.Equal(["Prod", "Prod", "Test"], servers.Select(s => s.DisplayName));
        Assert.Equal("Prod (host-b) (PostgreSQL)", FinOpsServerChoice.Label(servers[1]));
    }

    /// <summary>#14148: the left server list names the address of a shared name in the row, and of every server in the tooltip.</summary>
    [Fact]
    public void TheSidebar_ShowsTheAddressOfASharedName_AndEveryAddressInTheTooltip()
    {
        List<DarlingServer> servers =
        [
            new(1, "sql-a.example.com", "Sales Reporting", true, 16) { SameMachineAs = ["Billing"] },
            new(2, "sql-b.example.com", "Sales Reporting", true, null),
            new(3, "sql-c.example.com", "Billing", true, 16),
        ];
        DarlingServer.NameApart(servers);

        Assert.Equal(["sql-a.example.com", servers[0].VersionLabel, "same machine as Billing"], servers[0].SidebarDetail.Split(" | "));
        Assert.StartsWith("sql-b.example.com", servers[1].SidebarDetail, StringComparison.Ordinal);
        Assert.Equal(servers[2].VersionLabel, servers[2].SidebarDetail);
        Assert.Equal(servers.Select(s => s.ServerName), servers.Select(s => s.SidebarTooltip.Split('\n')[0]));
        Assert.Equal([2, 1, 1], servers.Select(s => s.SidebarTooltip.Split('\n').Length));
    }

    /// <summary>#14148: the Server column of both history grids, its sort and its filter tell two servers with one name apart. Job History
    /// learns of the second "Sales Reporting" after its rows are on the grid.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void HistoryRows_ShowTheAddressOfASharedName_AndTheColumnFilterFindsIt(bool jobs) => StaTestThread.Run(() =>
    {
        string[] names = ["Sales Reporting", "Sales Reporting", "Billing"];
        var registered = new Dictionary<int, (string, string)> { [1] = (names[0], "sql-a.example.com"), [3] = (names[2], "sql-c.example.com") };
        var service = new ViewerDataService(FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false");
        DataGrid grid;
        Action<ColumnFilterState> filter;
        if (jobs)
        {
            var tab = new JobHistoryTab { RegisteredServers = () => registered };
            tab.Initialize(service);
            grid = tab.JobHistoryDataGrid;
            filter = f => tab.FilterPopup_FilterApplied(null, new FilterAppliedEventArgs { FilterState = f });
            var rows = new[] { 1, 3 }.Select(id => new ViewerJobHistoryRow { ServerId = id, ServerName = names[id - 1], JobName = "nightly" }).ToList();
            tab.BindRows(rows);
            Assert.Equal(["Sales Reporting", "Billing"], Shown(grid));
            registered[2] = (names[1], "sql-b.example.com");
            tab.ApplyChoices(new([.. names.Select((n, i) => new JobHistoryFilterChoices.ServerChoice(i + 1, n))],
                new HashSet<int>(), new Dictionary<int, string>()), null, rows);
            Assert.Equal(["Sales Reporting", "Billing"], rows.Select(r => r.ServerName));
        }
        else
        {
            var tab = new AlertsHistoryTab { RegisteredServers = () => registered };
            registered[2] = (names[1], "sql-b.example.com");
            tab.Initialize(service);
            grid = tab.AlertsDataGrid;
            filter = f => tab.FilterPopup_FilterApplied(null, new FilterAppliedEventArgs { FilterState = f });
            var rows = new[] { 1, 3, 2 }.Select(id => new ViewerAlertRow
            {
                AlertTime = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc), ServerId = id, ServerName = names[id - 1], MetricName = "CPU",
                CurrentValue = 1, ThresholdValue = 1, AlertSent = true, NotificationType = "email", Muted = false,
            }).ToList();
            tab.ShowAlerts(rows);
            Assert.Equal(["Sales Reporting", "Billing", "Sales Reporting"], rows.Select(r => r.ServerName));
            Assert.Contains("Sales Reporting (sql-b.example.com)", Shown(grid));
        }

        Assert.Equal(["Sales Reporting (sql-a.example.com)", "Billing"], Shown(grid).Take(2));

        var column = ServerColumn(grid);
        Assert.True(string.IsNullOrEmpty(column.SortMemberPath) || column.SortMemberPath == ((Binding)column.Binding).Path.Path);
        filter(new ColumnFilterState
        {
            ColumnName = (string)((Panel)column.Header).Children.OfType<Button>().Single().Tag, Operator = FilterOperator.Contains, Value = "sql-a",
        });
        Assert.Equal(["Sales Reporting (sql-a.example.com)"], Shown(grid));
    });

    private static DataGridBoundColumn ServerColumn(DataGrid grid) => grid.Columns.OfType<DataGridBoundColumn>()
        .Single(c => c.Header is Panel header && header.Children.OfType<TextBlock>().Any(t => t.Text == "Server"));

    /// <summary>The Server column's text per row, read by the path the column is bound to.</summary>
    private static IEnumerable<string> Shown(DataGrid grid)
    {
        var path = ((Binding)ServerColumn(grid).Binding).Path.Path;
        return grid.Items.Cast<object>().Select(r => (string)r.GetType().GetProperty(path)!.GetValue(r)!).ToList();
    }

    [Fact]
    public void RegisteredServers_NameTwoServersApart_ByTheirWholeAddress() => Assert.Equal(
        [(1, "Prod (host-a:one)"), (2, "Prod (host-a:two)"), (3, "Test")],
        ViewerDataService.PickerServers(
        [
            new() { ServerId = 1, Name = "Prod", Host = "host-a", Database = "one" },
            new() { ServerId = 2, Name = "Prod", Host = "host-a", Database = "two" },
            new() { ServerId = 3, Name = "Test", Host = "host-c" },
        ]));

    [Fact]
    public void TheAgentIdentitiesPicker_NamesTwoServersApart_AndKeepsThePick() => StaTestThread.Run(() =>
    {
        var second = new AgentIdentityServer(2, "Prod", "host-b");
        var tab = new AgentIdentitiesTab();
        var read = new AgentIdentitiesRead([new AgentIdentityServer(1, "Prod", "host-a"), second], new AgentPermissionsRead(0, 0, true, []), [], [], [],
            new AgentActivityFilter(1, new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc), new DateTime(2026, 3, 8, 0, 0, 0, DateTimeKind.Utc)));

        tab.Show(read, second);
        var picked = Assert.IsType<AgentIdentityServer>(tab.ServerPicker.SelectedItem);
        tab.Show(read, picked);

        Assert.Equal(["All servers", "Prod (host-a)", "Prod (host-b)"], tab.ServerPicker.Items.OfType<AgentIdentityServer>().Select(s => s.ServerName));
        Assert.Equal(2, Assert.IsType<AgentIdentityServer>(tab.ServerPicker.SelectedItem).ServerId);
    });
}
