/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: the Collection Health tab's Sweep Pressure sub-tab, over health rows and the alert-read counter.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class SweepPressureSubTabTests
{
    private static List<CollectorHealthRow> Health() =>
    [
        new() { CollectorName = "wait_stats", AvgDurationMs = 6_000, P95DurationMs = 6_000, MaxDurationMs = 9_000, EffectiveFrequencyMinutes = 1 },
        new() { CollectorName = "no_cadence", AvgDurationMs = 90_000, P95DurationMs = 90_000, MaxDurationMs = 90_000, EffectiveFrequencyMinutes = 0 },
        new() { CollectorName = "gated", AvgDurationMs = 30_000, P95DurationMs = 30_000, MaxDurationMs = 30_000, EffectiveFrequencyMinutes = 1, EngineGated = true },
    ];

    [Fact]
    public void TheSharedFigures_LeaveOutACollectorWithNoCadence_AndAGatedOne()
    {
        var (pressure, heaviest) = LiteSweepPressure.From(Health());

        Assert.Equal(6_000, pressure.BusyMsPerMinute, 3);
        Assert.Equal("wait_stats", Assert.Single(heaviest).Collector);
    }

    [Fact]
    public void TheSubTab_FillsBothGridsFromTheHealthRows_AndAFailedReadSaysSo()
    {
        var shown = OnTab(tab =>
        {
            tab.ShowSweepPressure(Health());
            var stats = Rows(tab, "SweepPressureStatsGrid");
            var heaviest = Rows(tab, "HeaviestCollectorsGrid");
            tab.ShowSweepPressure([], readFailed: true);
            return (stats, heaviest, Failed: ((TextBlock)tab.FindName("SweepPressureNoDataMessage")).Text);
        });

        Assert.Equal((6, 1), (shown.stats, shown.heaviest));
        Assert.Equal(SweepPressurePanel.Unreadable, shown.Failed);
    }

    [Fact]
    public void TheAlertingReadsRow_NamesARecordedFailure_AndHidesTheColumnsThatHoldNothing()
    {
        /* A key no other test uses: the counter is the process's. */
        const string key = "sweep-subtab-alert-reads-12805";
        AlertReadFailureCounter.Shared.RecordReadFailure(key, "the sub-tab test read", 1_500);
        var reading = AlertReadFailureCounter.Shared.ReadFor(key);
        var untouched = AlertReadFailureCounter.Shared.ReadFor(key + "-none");

        var shown = OnTab(tab =>
        {
            tab.ShowAlertingReads(reading, null);
            var column = ((DataGrid)tab.FindName("AlertingReadsGrid")).Columns.Single(c => (string)c.Header == "Which read");
            var row = Assert.Single(((IEnumerable<AlertingReadsRow>)((DataGrid)tab.FindName("AlertingReadsGrid")).ItemsSource));
            var after = column.Visibility;
            tab.ShowAlertingReads(untouched, null);
            return (row, after, none: column.Visibility);
        });

        Assert.Equal(("1", "the sub-tab test read", "1.5 s"), (shown.row.ServerFailures, shown.row.Read, shown.row.RanFor));
        Assert.Equal((Visibility.Visible, Visibility.Collapsed), (shown.after, shown.none));
    }

    private static int Rows(ServerTab tab, string grid) =>
        ((DataGrid)tab.FindName(grid)).ItemsSource.Cast<object>().Count();

    private static T OnTab<T>(Func<ServerTab, T> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "SweepSubTab_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            return StaTestThread.Run(() => WithTheme(() =>
            {
                var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sweep-test", DisplayName = "sweep-test", IsEnabled = true };
                var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
                try
                {
                    return body(tab);
                }
                finally
                {
                    tab.StopRefresh();
                }
            }));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    /* The tab's markup names the theme's static resources, so the theme is merged for the build and removed after it. */
    private static T WithTheme<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            return body();
        }
        finally
        {
            if (added is not null) app.Resources.MergedDictionaries.Remove(added);
        }
    }

    [Fact]
    public void TheSharedFigures_LeaveOutACollectorSwitchedOff()
    {
        var rows = Health();
        LocalDataService.ApplyScheduledEnabled(rows, 1, (_, collector) => collector == "wait_stats" ? false : null);

        var (pressure, heaviest) = LiteSweepPressure.From(rows);

        Assert.Equal(0, pressure.BusyMsPerMinute);
        Assert.Empty(heaviest);
    }
}
