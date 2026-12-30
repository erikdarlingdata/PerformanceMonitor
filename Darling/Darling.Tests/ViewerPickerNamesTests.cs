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
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Darling.Storage;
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
