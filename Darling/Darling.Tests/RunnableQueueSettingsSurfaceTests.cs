/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5641 (Lane 2b): the Darling Viewer's Runnable Queue settings. The row carries the engine's defaults, compares and
/// saves all three columns, and the Settings window and the mute dialog name the alert. The MCP and web halves are
/// pinned in <c>DarlingMcpAlertToolsSurfaceAndSqlTests</c> and <c>AdminPageTests</c>.
/// </summary>
public sealed class RunnableQueueSettingsSurfaceTests
{
    [Fact]
    public void TheRow_StartsAtTheEnginesDefaults()
    {
        var row = new AlertSettingsRow();
        Assert.True(row.RunnableQueueEnabled);
        Assert.Equal(RunnableQueueEvaluator.DefaultWarningPerScheduler, row.RunnableQueueWarningPerScheduler);
        Assert.Equal(RunnableQueueEvaluator.DefaultCriticalPerScheduler, row.RunnableQueueCriticalPerScheduler);
        Assert.Equal(8, row.RunnableQueueWarningPerScheduler);
        Assert.Equal(16, row.RunnableQueueCriticalPerScheduler);
    }

    [Fact]
    public void ValueEquals_NoticesEachOfTheThreeColumns()
    {
        Assert.True(new AlertSettingsRow().ValueEquals(new AlertSettingsRow()));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueEnabled = false }));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueWarningPerScheduler = 9 }));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueCriticalPerScheduler = 17 }));
    }

    [Fact]
    public void TheUpsertAndTheSelect_CarryTheThreeColumns_InTheOrdinalsTheReaderUses()
    {
        foreach (var column in new[] { "runnable_queue_enabled", "runnable_queue_warning_per_scheduler", "runnable_queue_critical_per_scheduler" })
        {
            Assert.Contains(column, ViewerDataService.AlertSettingsSelectSql, StringComparison.Ordinal);
            Assert.Contains(column + " = EXCLUDED." + column, ViewerDataService.AlertSettingsUpsertSql, StringComparison.Ordinal);
        }

        // Appended, so every older ordinal keeps its place: the select carries the three columns in order, and V179's
        // three (#5640) follow them (ClientTimeoutsSettingsSurfaceTests pins that tail and the total).
        Assert.Contains(
            "runnable_queue_enabled, runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler, client_timeouts_enabled",
            ViewerDataService.AlertSettingsSelectSql, StringComparison.Ordinal);
        Assert.Contains("$73,", ViewerDataService.AlertSettingsUpsertSql, StringComparison.Ordinal);
    }




}
