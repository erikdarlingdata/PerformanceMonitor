/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13319: a selected row is painted in the accent color, on which the status colors cannot be read. In every grid of the pages below each
/// text of a selected row is readable on its cell, and a row that is not selected keeps its status colors.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class SelectedRowContrastTests
{
    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void EveryTextOfASelectedRow_IsReadable_AndAnUnselectedRowKeepsItsStatusColors(string theme)
    {
        var dir = Path.Combine(Path.GetTempPath(), "SelectedRow_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        SelectedRowProbe.Reading reading;
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            reading = StaTestThread.Run(() => WithTheme(theme, () => SelectedRowProbe.Read(
                new FinOpsTab(),
                new ServerTab(
                    new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "selected-row", DisplayName = "selected-row", IsEnabled = true },
                    duckDb,
                    new CredentialResolver(new CredentialService(), null)),
                new AvailabilityGroupsTab(),
                new AlertsHistoryTab(),
                new JobHistoryTab())));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }

        Assert.True(reading.UnreadableOnSelection.Count == 0, $"{theme}: {reading.UnreadableOnSelection.Count} texts{Environment.NewLine}"
            + string.Join(Environment.NewLine, reading.UnreadableOnSelection));
        /* #13345: the two colors of a change are the theme's, and readable on a plain and on an alternating row. */
        var (worse, better) = theme == "DarkTheme" ? ("#FFFF6B6B", "#FF4EC9B0") : ("#FFB71C1C", "#FF1B5E20");
        var rowColors = StaTestThread.Run(() => WithTheme(theme, () => new[]
        {
            (Color)Application.Current!.Resources["BackgroundDarkColor"], (Color)Application.Current!.Resources["AlternatingRowColor"],
        }));
        Assert.All(
            reading.Unselected.Where(t => t.Column is "DurationDeltaDisplay" or "CpuDeltaDisplay" && t.Where.EndsWith("ComparisonGrid", StringComparison.Ordinal)),
            t => Assert.All(rowColors, row => Assert.True(WcagContrast.Ratio(t.Color!.Value, row) >= WcagContrast.TextMinimum,
                $"{theme} {t.Where}.{t.Column}: {WcagContrast.Format(WcagContrast.Ratio(t.Color!.Value, row))}")));
        /* #13732: the FinOps status colors are the theme's too. */
        var (good, warning, bad) = StaTestThread.Run(() => WithTheme(theme, () =>
            (Fill("ComparisonBetterBrush").ToString(), Fill("PlanWarningTextBrush").ToString(), Fill("PlanWarningCriticalTextBrush").ToString())));
        foreach (var (column, color) in new[]
                 {
                     ("StatusDisplay", warning), ("ProvisioningDisplay", bad), ("ImpactScore", good), ("HealthDisplay", bad),
                     ("LicenseWarning", bad), ("StatusBadge", "#FFFF6B6B"), ("DurationDeltaDisplay", worse), ("CpuDeltaDisplay", better),
                 })
        {
            /* Other grids have a column of the same name with no status color. */
            var drawn = reading.Unselected
                .Where(t => t.Column == column && (t.Where.StartsWith("FinOpsTab.", StringComparison.Ordinal) || t.Where.EndsWith("ComparisonGrid", StringComparison.Ordinal)))
                .ToList();
            Assert.NotEmpty(drawn);
            Assert.All(drawn, t => Assert.Equal(color, t.Color?.ToString()));
        }

        Assert.Equal(4, reading.Unselected.Count(t => t.HasHeat));
    }

    /// <summary>#13732: on a plain, an alternating and a hovered row.</summary>
    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void EveryFinOpsStatusText_IsReadableOnEveryRowFill(string theme)
    {
        var (texts, plain, fills) = StaTestThread.Run(() => WithTheme(theme, () => (
            SelectedRowProbe.ReadFinOpsStates(() => new FinOpsTab()),
            Fill("ForegroundBrush"),
            new[] { "BackgroundDarkBrush", "AlternatingRowBrush", "BackgroundLighterBrush" }.Select(Fill).ToArray())));
        var status = texts.Where(t => SelectedRowProbe.FinOpsStatusColumns.Contains(t.Text.Column)
            || t.Text.Column is "LicenseWarning" or "HardwareUnavailableReason").ToList();
        Assert.All(SelectedRowProbe.FinOpsStatusColumns, column => Assert.Equal(3, status
            .Where(t => t.Text.Column == column && t.State != "no score" && t.Text.Color != plain).Select(t => t.State).Distinct().Count()));
        var unreadable = status.SelectMany(t => fills.Select(fill => (t, fill, Ratio: WcagContrast.Ratio(t.Text.Color!.Value, fill))))
            .Where(x => x.Ratio < WcagContrast.TextMinimum)
            .Select(x => $"{x.t.Text.Where}.{x.t.Text.Column} {x.t.State}: {x.t.Text.Color} on {x.fill}, {WcagContrast.Format(x.Ratio)}").ToList();
        Assert.True(unreadable.Count == 0, theme + Environment.NewLine + string.Join(Environment.NewLine, unreadable));
    }

    /// <summary>#13732: the badges of the Utilization page keep one fill per state in every theme.</summary>
    [Theory]
    [InlineData("RIGHT_SIZED")]
    [InlineData("OVER_PROVISIONED")]
    [InlineData("UNDER_PROVISIONED")]
    [InlineData("")]
    public void TheUtilizationBadges_CanBeReadOnTheirFill(string verdict)
    {
        var badges = StaTestThread.Run(() => WithTheme("LightTheme", () =>
        {
            var tab = new FinOpsTab();
            var data = new UtilizationEfficiencyRow { ProvisioningStatus = verdict };
            typeof(FinOpsTab).GetMethod("UpdateUtilizationSummary", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, [data]);
            return new[] { "ProvisioningStatus", "HealthScore" }.Select(name => (name,
                Text: ((SolidColorBrush)((TextBlock)tab.FindName("" + name + "Text")).Foreground).Color,
                Fill: ((SolidColorBrush)((Border)tab.FindName("" + name + "Border")).Background).Color)).ToArray();
        }));
        Assert.All(badges, b => Assert.True(WcagContrast.Ratio(b.Text, b.Fill) >= WcagContrast.TextMinimum,
            $"{b.name}: {b.Text} on {b.Fill}, {WcagContrast.Format(WcagContrast.Ratio(b.Text, b.Fill))}"));
    }

    private static Color Fill(string key) => ((SolidColorBrush)Application.Current!.FindResource(key)).Color;

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri($"pack://application:,,,/PerformanceMonitorLite;component/Themes/{theme}.xaml") },
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") },
        };
        added.ForEach(app.Resources.MergedDictionaries.Add);
        try
        {
            return body();
        }
        finally
        {
            added.ForEach(dictionary => app.Resources.MergedDictionaries.Remove(dictionary));
        }
    }
}
