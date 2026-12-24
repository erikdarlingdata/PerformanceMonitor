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
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's Client Timeouts settings surfaces (#5640), the twin of <c>RunnableQueueSettingsSurfaceTests</c>: the Settings
/// window's save rules, the three settings-file keys the window writes and <c>App</c> loads, the sample file (alert ON by
/// default), the engine settings the statics project onto, and the MCP <c>get_alert_settings</c> group. Shares the
/// "app-alert-statics" collection because two tests read and write the App statics.
/// </summary>
[Collection("app-alert-statics")]
public sealed class ClientTimeoutsSettingsSurfaceTests
{
    /* ---------------- the save rules ---------------- */

    [Theory]
    [InlineData("10", "60")]
    [InlineData("1", "1")]
    [InlineData(" 4 ", "40")]
    public void AValidPair_IsAccepted_AndReturnedAsTyped(string warning, string critical)
    {
        var errors = new List<string>();

        var (w, c) = ClientTimeoutsBarsInput.Validate(warning, critical, errors);

        Assert.Empty(errors);
        Assert.Equal(int.Parse(warning.Trim()), w);
        Assert.Equal(int.Parse(critical.Trim()), c);
    }

    [Theory]
    [InlineData("0", "60", ClientTimeoutsBarsInput.WarningInvalidMessage)]
    [InlineData("-3", "60", ClientTimeoutsBarsInput.WarningInvalidMessage)]
    [InlineData("abc", "60", ClientTimeoutsBarsInput.WarningInvalidMessage)]
    [InlineData("", "60", ClientTimeoutsBarsInput.WarningInvalidMessage)]
    [InlineData("10", "0", ClientTimeoutsBarsInput.CriticalInvalidMessage)]
    [InlineData("10", "1.5", ClientTimeoutsBarsInput.CriticalInvalidMessage)]
    [InlineData("10", "9", ClientTimeoutsBarsInput.CriticalBelowWarningMessage)]
    public void ABadPair_IsRefusedWithAMessage(string warning, string critical, string expectedMessage)
    {
        var errors = new List<string>();

        ClientTimeoutsBarsInput.Validate(warning, critical, errors);

        Assert.Contains(expectedMessage, errors);
    }

    [Fact]
    public void BothBarsBad_ReportsBothMessages_AndNoOrderingMessage()
    {
        var errors = new List<string>();

        ClientTimeoutsBarsInput.Validate("x", "y", errors);

        Assert.Equal(
            new[] { ClientTimeoutsBarsInput.WarningInvalidMessage, ClientTimeoutsBarsInput.CriticalInvalidMessage },
            errors.ToArray());
    }

    /// <summary>The window refuses what the engine would rewrite, so a pair the window accepts is a pair the engine reads back unchanged.</summary>
    [Theory]
    [InlineData(1, 1)]
    [InlineData(10, 60)]
    [InlineData(25, 25)]
    public void APairTheWindowAccepts_IsOneTheEngineClampLeavesAlone(int warning, int critical)
    {
        var errors = new List<string>();
        var (w, c) = ClientTimeoutsBarsInput.Validate(warning.ToString(), critical.ToString(), errors);

        Assert.Empty(errors);
        Assert.Equal((w, c), AttentionEvaluator.ClampBars(w, c));
    }

    /* ---------------- the settings file ---------------- */

    [Fact]
    public void TheMuteFields_ShowDatabaseAndClientApp_ForClientTimeouts()
    {
        /* The alert's top database and top client application (the pre-fill) are saved only when both fields show. */
        Assert.Equal(AttentionEvaluator.MetricName, PerformanceMonitor.Notifications.AlertFamily.ClientTimeoutsMetric);
        Assert.True(PerformanceMonitor.Notifications.MuteRulePatternFields.AllowsDatabase(AttentionEvaluator.MetricName));
        Assert.True(PerformanceMonitor.Notifications.MuteRulePatternFields.AllowsClientApp(AttentionEvaluator.MetricName));
    }

    /* ---------------- the engine's view of the statics ---------------- */

    [Fact]
    public void TheEngineSettings_ReadTheStatics_ThroughTheClamp()
    {
        var (enabled, warning, critical) = (App.AlertClientTimeoutsEnabled, App.AlertClientTimeoutsWarningPerMinute, App.AlertClientTimeoutsCriticalPerMinute);
        try
        {
            App.AlertClientTimeoutsEnabled = true;
            App.AlertClientTimeoutsWarningPerMinute = 0;
            App.AlertClientTimeoutsCriticalPerMinute = 0;
            var floor = new AppAlertEngineSettings();
            Assert.True(floor.ClientTimeoutsEnabled);
            Assert.Equal(1, floor.ClientTimeoutsWarningPerMinute);
            Assert.Equal(1, floor.ClientTimeoutsCriticalPerMinute);

            App.AlertClientTimeoutsWarningPerMinute = 30;
            App.AlertClientTimeoutsCriticalPerMinute = 12;
            var crossed = new AppAlertEngineSettings();
            Assert.Equal(30, crossed.ClientTimeoutsWarningPerMinute);
            Assert.Equal(30, crossed.ClientTimeoutsCriticalPerMinute);
        }
        finally
        {
            App.AlertClientTimeoutsEnabled = enabled;
            App.AlertClientTimeoutsWarningPerMinute = warning;
            App.AlertClientTimeoutsCriticalPerMinute = critical;
        }
    }

    /* ---------------- MCP ---------------- */

    [Fact]
    public async Task GetAlertSettings_ReportsTheClientTimeoutsGroup_WithTheBarsTheEngineActuallyUses()
    {
        var (enabled, warning, critical) = (App.AlertClientTimeoutsEnabled, App.AlertClientTimeoutsWarningPerMinute, App.AlertClientTimeoutsCriticalPerMinute);
        try
        {
            App.AlertClientTimeoutsEnabled = true;
            App.AlertClientTimeoutsWarningPerMinute = 12;
            App.AlertClientTimeoutsCriticalPerMinute = 5;     /* below Warning: the engine raises it */

            var json = await McpAlertTools.GetAlertSettings();
            var group = JsonDocument.Parse(json).RootElement.GetProperty("client_timeouts");

            Assert.Equal(
                new[] { "enabled", "warning_per_minute", "critical_per_minute", "warning_multiple", "critical_multiple" },
                group.EnumerateObject().Select(p => p.Name).ToArray());
            Assert.True(group.GetProperty("enabled").GetBoolean());
            Assert.Equal(12, group.GetProperty("warning_per_minute").GetInt32());
            Assert.Equal(12, group.GetProperty("critical_per_minute").GetInt32());
        }
        finally
        {
            App.AlertClientTimeoutsEnabled = enabled;
            App.AlertClientTimeoutsWarningPerMinute = warning;
            App.AlertClientTimeoutsCriticalPerMinute = critical;
        }
    }
}
