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
    public void ValueEquals_NoticesEachOfTheThreeColumns()
    {
        Assert.True(new AlertSettingsRow().ValueEquals(new AlertSettingsRow()));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueEnabled = false }));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueWarningPerScheduler = 9 }));
        Assert.False(new AlertSettingsRow().ValueEquals(new AlertSettingsRow { RunnableQueueCriticalPerScheduler = 17 }));
    }




}
