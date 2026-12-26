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
using System.Windows;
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
        foreach (var (column, color) in new[]
                 {
                     ("StatusDisplay", "#FFF39C12"), ("ProvisioningDisplay", "#FFE74C3C"), ("ImpactScore", "#FF27AE60"), ("HealthDisplay", "#FFE74C3C"),
                     ("LicenseWarning", "#FFE74C3C"), ("StatusBadge", "#FFFF6B6B"), ("DurationDeltaDisplay", "#FFFF6B6B"), ("CpuDeltaDisplay", "#FF4EC9B0"),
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
