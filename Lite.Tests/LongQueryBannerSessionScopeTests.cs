/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Darling.Tests;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's Long Queries banner, shown while the long-query completion trace is off. Its last sentence says where
/// turning the trace on creates the Extended Events session. On Azure SQL Database the session is per monitored
/// database (<c>LongQueryCompletionsCollector.RunsPerDatabase</c>), so the banner says so for that target and keeps
/// the server wording for every other one.
/// </summary>
public sealed class LongQueryBannerSessionScopeTests
{
    [Fact]
    public void TheLiteBanner_OnAzureSqlDatabase_SaysEachMonitoredDatabase_NotThisServer()
    {
        var text = ServerTab.LongQueriesDisabledText(isAzureSqlDatabase: true);

        Assert.EndsWith(
            "Enabling it creates this install's Extended Events session in each monitored database. Disabling it drops that session from every database that has it, except where another registration of that database still has the trace on. A database that is also monitored as its own server follows that server's setting.",
            text,
            StringComparison.Ordinal);
        Assert.DoesNotContain("session on this server", text, StringComparison.Ordinal);
        Assert.Contains("Settings → Collector Schedules → Edit (Default or per-server)", text, StringComparison.Ordinal);
    }

    [Fact]
    public void TheLiteBanner_OnAnyOtherTarget_KeepsTheServerSentence()
    {
        var text = ServerTab.LongQueriesDisabledText(isAzureSqlDatabase: false);

        Assert.EndsWith(
            "Enabling it creates this install's Extended Events session on this server. Disabling it drops that session, unless another registration of this install on the same instance still has the trace on.",
            text,
            StringComparison.Ordinal);
        Assert.DoesNotContain("monitored database", text, StringComparison.Ordinal);
    }

    [Fact]
    public void TheLiteBanner_NamesTheSessionAsThisInstalls_NotAsOneSessionEveryInstallShares()
    {
        foreach (var isAzureSqlDatabase in new[] { true, false })
        {
            var text = ServerTab.LongQueriesDisabledText(isAzureSqlDatabase);

            Assert.Contains("this install's Extended Events session", text, StringComparison.Ordinal);
            Assert.DoesNotContain("PerformanceMonitor_LongQueryCompletions", text, StringComparison.Ordinal);
        }
    }


}
