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
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>#14110: Lite's server pickers tell two servers with one display name apart.</summary>
public sealed class ServerPickerNamesTests
{
    [Fact]
    public void TheServerList_NamesTwoServersApart_UntilOneIsRenamed()
    {
        var dir = Directory.CreateTempSubdirectory("pmlite-14110-").FullName;
        try
        {
            var manager = new ServerManager(dir);
            var first = new ServerConnection { ServerName = "host-a", DisplayName = "Prod" };
            manager.AddServer(first);
            manager.AddServer(new ServerConnection { ServerName = "host-b", DisplayName = "Prod" });
            manager.AddServer(new ServerConnection { ServerName = "host-c", DisplayName = "Test" });

            Assert.Equal(["Prod (host-a)", "Prod (host-b)", "Test"], manager.GetAllServers().Select(s => s.PickerName).Order(StringComparer.Ordinal));

            first.DisplayName = "Old";

            Assert.Equal(["Old", "Prod", "Test"], manager.GetAllServers().Select(s => s.ToString()).Order(StringComparer.Ordinal));
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
}
