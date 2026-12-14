/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5640 round 2: "Mute this alert" on a Client Timeouts alert makes the SAME rule (database + client application) in
/// Lite, the viewer and the web page. The two desktop dialogs hid the Database field for the metric, so the pre-fill
/// from the alert was dropped on save; this pins the metric item, both visibility gates and the save path in both,
/// and the web page's side of the same click.
/// </summary>
public sealed class MuteDialogClientTimeoutsParityTests
{
    private static readonly DateTime Now = new(2026, 10, 12, 12, 0, 0, DateTimeKind.Utc);

    private static readonly (string App, string[] Xaml, string[] Code)[] Dialogs =
    {
        ("viewer", new[] { "Darling", "PerformanceMonitor.Darling.Viewer", "MuteRuleEditDialog.xaml" },
            new[] { "Darling", "PerformanceMonitor.Darling.Viewer", "MuteRuleEditDialog.xaml.cs" }),
        ("Lite", new[] { "Lite", "Windows", "MuteRuleDialog.xaml" },
            new[] { "Lite", "Windows", "MuteRuleDialog.xaml.cs" }),
    };

    [Fact]
    public void BothDialogs_ListClientTimeouts_AfterRunnableQueue_FromTheSharedConstant()
    {
        Assert.Equal(AttentionEvaluator.MetricName, AlertFamily.ClientTimeoutsMetric);

        foreach (var (app, xamlPath, codePath) in Dialogs)
        {
            var xaml = RepoFile.ReadRepoFile(xamlPath);
            var code = RepoFile.ReadRepoFile(codePath);

            Assert.Contains("xmlns:n=\"clr-namespace:PerformanceMonitor.Notifications;assembly=PerformanceMonitor.Notifications\"", xaml, StringComparison.Ordinal);
            var runnable = xaml.IndexOf("<ComboBoxItem Content=\"Runnable Queue\"/>", StringComparison.Ordinal);
            var item = xaml.IndexOf("<ComboBoxItem Content=\"{x:Static n:AlertFamily.ClientTimeoutsMetric}\"/>", StringComparison.Ordinal);
            Assert.True(runnable >= 0 && item > runnable, $"{app}: the metric list names Client Timeouts after Runnable Queue");

            /* No new literal: the code names the metric only through the constant. */
            Assert.DoesNotContain("\"Client Timeouts\"", code, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void BothDialogs_ShowTheDatabaseAndClientApplicationFields_ForClientTimeouts_AndSaveThePrefill()
    {
        foreach (var (app, _, codePath) in Dialogs)
        {
            var code = RepoFile.ReadRepoFile(codePath);

            if (app == "Lite")
            {
                /* Lite's dialog asks the shared MuteRulePatternFields list (#9639), which the MCP mute rule tools read too. The gate lives there. */
                var fields = RepoFile.ReadRepoFile("Lite", "Services", "MuteRulePatternFields.cs");
                Assert.Contains("bool showDatabase = MuteRulePatternFields.AllowsDatabase(metric);", code, StringComparison.Ordinal);
                Assert.Contains("bool showClientApp = MuteRulePatternFields.AllowsClientApp(metric);", code, StringComparison.Ordinal);
                Assert.True(Regex.IsMatch(fields, @"AllowsDatabase\(string\? metric\) =>[^;]*or AlertFamily\.ClientTimeoutsMetric;"), "Lite: AllowsDatabase lists the metric");
                Assert.True(Regex.IsMatch(fields, @"AllowsClientApp\(string\? metric\) => [^;]*metric is AlertFamily\.ClientTimeoutsMetric;"), "Lite: AllowsClientApp lists the metric");
            }
            else
            {
                Assert.True(Regex.IsMatch(code, @"bool showDatabase = [^;]*or AlertFamily\.ClientTimeoutsMetric;"), $"{app}: showDatabase lists the metric");
                Assert.Contains("bool showClientApp = metric is null or \"(any)\" or AlertFamily.ClientTimeoutsMetric;", code, StringComparison.Ordinal);
            }

            /* The pre-fill from the alert's context, and the save that keeps each pattern only while its box is visible. */
            Assert.Contains("DatabasePatternBox.Text = context.DatabaseName;", code, StringComparison.Ordinal);
            Assert.Contains("ClientAppPatternBox.Text = context.ClientAppName;", code, StringComparison.Ordinal);
            Assert.Contains("Rule.DatabasePattern = DatabasePatternBox.Visibility == Visibility.Visible", code, StringComparison.Ordinal);
            Assert.Contains("Rule.ClientAppPattern = ClientAppPatternBox.Visibility == Visibility.Visible", code, StringComparison.Ordinal);
            Assert.Contains("SelectMetric(context.MetricName);", code, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheSavedRule_IsDatabasePlusApp_AndMutesThatAlertOnly()
    {
        /* What the dialogs save once both boxes are visible and pre-filled from the alert's top database and top application. */
        var alert = new AlertMuteContext { ServerName = "sql01", MetricName = AlertFamily.ClientTimeoutsMetric, DatabaseName = "sales", ClientAppName = "etl-job" };
        var saved = new MuteRule
        {
            ServerName = alert.ServerName,
            MetricName = alert.MetricName,
            DatabasePattern = alert.DatabaseName,
            ClientAppPattern = alert.ClientAppName,
        };

        Assert.True(saved.MatchesAt(alert, Now));
        Assert.False(saved.MatchesAt(new AlertMuteContext { ServerName = "sql01", MetricName = alert.MetricName, DatabaseName = "hr", ClientAppName = "etl-job" }, Now));
        Assert.False(saved.MatchesAt(new AlertMuteContext { ServerName = "sql01", MetricName = alert.MetricName, DatabaseName = "sales", ClientAppName = "ssms" }, Now));
        Assert.False(saved.MatchesEveryAlert);
    }

    [Fact]
    public void TheWebPage_SavesTheSameTwoPatterns_ForTheSameAlert()
    {
        var context = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "mute-context.js");
        Assert.Contains("database_pattern: d.database,", context, StringComparison.Ordinal);
        Assert.Contains("client_app_pattern: d.clientApp,", context, StringComparison.Ordinal);

        var rules = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "mute-rules.js");
        Assert.Contains("key: \"database_pattern\"", rules, StringComparison.Ordinal);
        Assert.Contains("key: \"client_app_pattern\"", rules, StringComparison.Ordinal);
    }
}

