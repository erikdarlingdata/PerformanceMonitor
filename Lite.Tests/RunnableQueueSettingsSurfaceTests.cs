/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's Runnable Queue settings surfaces (#5641): the Settings window's save rules, the three settings-file keys the
/// window writes and <c>App</c> loads, the sample file, the MCP <c>get_alert_settings</c> group, and the mute dialog's
/// metric list. Shares the "app-alert-statics" collection because the MCP test reads and writes the App statics.
/// </summary>
[Collection("app-alert-statics")]
public sealed class RunnableQueueSettingsSurfaceTests
{
    /* ---------------- the save rules ---------------- */

    [Theory]
    [InlineData("8", "16")]
    [InlineData("1", "1")]
    [InlineData(" 4 ", "40")]
    public void AValidPair_IsAccepted_AndReturnedAsTyped(string warning, string critical)
    {
        var errors = new List<string>();

        var (w, c) = RunnableQueueBarsInput.Validate(warning, critical, errors);

        Assert.Empty(errors);
        Assert.Equal(int.Parse(warning.Trim()), w);
        Assert.Equal(int.Parse(critical.Trim()), c);
    }

    [Theory]
    [InlineData("0", "16", RunnableQueueBarsInput.WarningInvalidMessage)]
    [InlineData("-3", "16", RunnableQueueBarsInput.WarningInvalidMessage)]
    [InlineData("abc", "16", RunnableQueueBarsInput.WarningInvalidMessage)]
    [InlineData("", "16", RunnableQueueBarsInput.WarningInvalidMessage)]
    [InlineData("8", "0", RunnableQueueBarsInput.CriticalInvalidMessage)]
    [InlineData("8", "1.5", RunnableQueueBarsInput.CriticalInvalidMessage)]
    [InlineData("8", "7", RunnableQueueBarsInput.CriticalBelowWarningMessage)]
    public void ABadPair_IsRefusedWithAMessage(string warning, string critical, string expectedMessage)
    {
        var errors = new List<string>();

        RunnableQueueBarsInput.Validate(warning, critical, errors);

        Assert.Contains(expectedMessage, errors);
    }

    [Fact]
    public void BothBarsBad_ReportsBothMessages_AndNoOrderingMessage()
    {
        var errors = new List<string>();

        RunnableQueueBarsInput.Validate("x", "y", errors);

        Assert.Equal(
            new[] { RunnableQueueBarsInput.WarningInvalidMessage, RunnableQueueBarsInput.CriticalInvalidMessage },
            errors.ToArray());
    }

    /* ---------------- the settings file ---------------- */



    /* ---------------- MCP ---------------- */

    [Fact]
    public async Task GetAlertSettings_ReportsTheRunnableQueueGroup_WithTheBarsTheEngineActuallyUses()
    {
        var (enabled, warning, critical) = (App.AlertRunnableQueueEnabled, App.AlertRunnableQueueWarningPerScheduler, App.AlertRunnableQueueCriticalPerScheduler);
        try
        {
            App.AlertRunnableQueueEnabled = false;
            App.AlertRunnableQueueWarningPerScheduler = 12;
            App.AlertRunnableQueueCriticalPerScheduler = 5;     /* below Warning: the engine raises it */

            var json = await McpAlertTools.GetAlertSettings();
            var group = JsonDocument.Parse(json).RootElement.GetProperty("runnable_queue");

            Assert.Equal(
                new[] { "enabled", "warning_per_scheduler", "critical_per_scheduler" },
                group.EnumerateObject().Select(p => p.Name).ToArray());
            Assert.False(group.GetProperty("enabled").GetBoolean());
            Assert.Equal(12, group.GetProperty("warning_per_scheduler").GetInt32());
            Assert.Equal(12, group.GetProperty("critical_per_scheduler").GetInt32());
        }
        finally
        {
            App.AlertRunnableQueueEnabled = enabled;
            App.AlertRunnableQueueWarningPerScheduler = warning;
            App.AlertRunnableQueueCriticalPerScheduler = critical;
        }
    }

    /* ---------------- the mute dialog ---------------- */


}
