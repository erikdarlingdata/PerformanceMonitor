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
using Darling.Tests;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8144: Lite's real server tab, built off screen and fed made-up rows through every chart's own update method. Every chart host the
/// tab holds sits in a <see cref="ChartPanel"/> card with a title (the chart's name), and the Y axis of every chart that drew carries
/// only its unit: a name or a parenthesised unit left in the axis title is the defect the card replaces. Read from the rendered
/// controls, not from the markup.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class ServerTabChartCardsTests
{
    private static readonly BindingFlags Instance = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

    /// <summary>
    /// The blocking charts used to carry the collector that answered in their Y axis title. The axis is only the unit now, so the card's
    /// subtitle names the collector, and only when the chart drew rows (the empty chart names nothing).
    /// </summary>
    [Fact]
    public void TheBlockingCharts_NameTheCollectorInTheCardSubtitle_OnlyWhenTheyDrawRows()
    {
        var t0 = DateTime.UtcNow.AddHours(-1);
        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            static string Subtitle(WpfPlot chart) => ServerTab.CardOf(chart)!.Subtitle;
            static string AxisOf(WpfPlot chart) => chart.Plot.Axes.Left.Label.Text;

            tab.UpdateBlockingDurationChart(new List<BlockingDurationStatsPoint> { new(t0, 2, 500, 300, 250, "DMV snapshot") }, 24, null, null);
            tab.UpdateBlockingTotalDurationChart(new List<BlockingDurationStatsPoint> { new(t0, 2, 500, 300, 250, "blocked-process-report") }, 24, null, null);
            tab.UpdateBlockingTrendChart(new List<TrendPoint> { new() { Time = t0, Count = 2, Source = "DMV snapshot" } }, 24, null, null);
            Expect(found, "duration subtitle", Subtitle(tab.BlockingDurationChart), "Source: DMV snapshot");
            Expect(found, "total duration subtitle", Subtitle(tab.BlockingTotalDurationChart), "Source: blocked process report");
            Expect(found, "duration axis", AxisOf(tab.BlockingDurationChart), "ms");
            Expect(found, "snapshot trend axis", AxisOf(tab.BlockingTrendChart), "snapshots/min");

            tab.UpdateBlockingTrendChart(new List<TrendPoint> { new() { Time = t0, Count = 2, Source = "blocked-process-report" } }, 24, null, null);
            Expect(found, "report trend axis", AxisOf(tab.BlockingTrendChart), "reports/min");

            tab.UpdateBlockingDurationChart(new List<BlockingDurationStatsPoint>(), 24, null, null);
            tab.UpdateBlockingTotalDurationChart(new List<BlockingDurationStatsPoint>(), 24, null, null);
            Expect(found, "empty duration subtitle", Subtitle(tab.BlockingDurationChart), string.Empty);
            Expect(found, "empty total duration subtitle", Subtitle(tab.BlockingTotalDurationChart), string.Empty);
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>#12805: a panel shows a long sentence of its own shortened, and still gives way to the note and takes it back.</summary>
    [Fact]
    public void APanelShowingItsShortenedSentence_StillGivesWayToTheNothingCollectedNote()
    {
        const string own = "The trace_flags collector found no trace flags enabled on this server in this window. "
            + "A flag set for one session only is not listed.";

        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            var block = (TextBlock)tab.FindName("TraceFlagsNoDataMessage");
            block.Text = own;
            typeof(ServerTab).GetMethod("KeepOwnEmptyTexts", Instance)!.Invoke(tab, null);
            PerformanceMonitor.Ui.EmptyState.SetMessage(block, own);
            var shortened = block.Text;
            Assert.NotEqual(own, shortened);

            var apply = typeof(ServerTab).GetMethod("ApplyNothingCollectedNote", Instance)!;
            var nothing = typeof(ServerTab).GetField("_nothingCollected", Instance)!;

            nothing.SetValue(tab, true);
            apply.Invoke(tab, null);
            Expect(found, "nothing collected", block.Text, ServerTab.NothingCollectedNote("chart-cards-test", isEnabled: true));

            nothing.SetValue(tab, false);
            apply.Invoke(tab, null);
            Expect(found, "collected", block.Text, shortened);
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>#12900: the severe errors panel says nothing was collected while that holds, its own sentence after, and the engine's
    /// sentence whatever was collected.</summary>
    [Fact]
    public void TheSevereErrorsPanel_GivesNoAllClear_WhileNothingWasEverCollected()
    {
        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            var block = (TextBlock)tab.FindName("SevereErrorsNoDataMessage");
            var own = block.Text;
            var load = typeof(ServerTab).GetMethod("ShowEventEmptyState", Instance)!;
            var apply = typeof(ServerTab).GetMethod("ApplyNothingCollectedNote", Instance)!;
            var nothing = typeof(ServerTab).GetField("_nothingCollected", Instance)!;
            typeof(ServerTab).GetMethod("KeepOwnEmptyTexts", Instance)!.Invoke(tab, null);
            void Draw(bool nothingCollected)
            {
                nothing.SetValue(tab, nothingCollected);
                load.Invoke(tab, new object[] { block, 0, "system_health_events" });
                apply.Invoke(tab, null);
            }

            Draw(true);
            Expect(found, "nothing collected", block.Text, ServerTab.NothingCollectedNote("chart-cards-test", isEnabled: true));

            var skip = typeof(ServerTab).GetMethod("SetSkipNote", Instance)!;
            skip.Invoke(tab, new object?[] { block, null });
            Expect(found, "nothing collected, after the sub-tab's own refresh", block.Text, ServerTab.NothingCollectedNote("chart-cards-test", isEnabled: true));

            skip.Invoke(tab, new object?[] { block, "skipped" });
            Draw(true);
            Expect(found, "skipped run", block.Text, "skipped");
            skip.Invoke(tab, new object?[] { block, null });

            /* The note and its removal leave alone whatever else a loader wrote: the engine's sentence on one panel, a skipped
               run on another that said the note before. */
            var scheduler = (TextBlock)tab.FindName("CpuSchedulerNoDataMessage");
            scheduler.Text = "engine";
            var tempDb = (TextBlock)tab.FindName("TempDbNoDataMessage");
            tempDb.Text = ServerTab.NothingCollectedNote("chart-cards-test", isEnabled: true);
            Draw(true);
            Expect(found, "engine sentence", scheduler.Text, "engine");
            tempDb.Text = "skipped";

            Draw(false);
            Expect(found, "collected", block.Text, own);
            Expect(found, "skipped run after the first collection", tempDb.Text, "skipped");

            typeof(ServerTab).GetField("_engineEdition", Instance)!.SetValue(tab, PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
            Draw(true);
            Expect(found, "engine gap", block.Text,
                PerformanceMonitor.Ui.EmptyState.ShownText(ServerTab.SystemHealthGapNote("chart-cards-test", isAzureSqlDatabase: true)!));
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>A card whose chart drew only zeros says so in its header, and says nothing once a value is drawn.</summary>
    [Fact]
    public void AChartOfAllZeros_ShowsZeroThroughoutInItsCardHeader()
    {
        var t0 = DateTime.UtcNow.AddHours(-1);
        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            static string Header(WpfPlot chart) => ServerTab.CardOf(chart)!.HeaderContent is TextBlock t ? t.Text : string.Empty;
            static TrendPoint Point(DateTime t, int count) => new() { Time = t, Count = count, Source = "blocked-process-report" };

            tab.UpdateBlockingTrendChart(new List<TrendPoint> { Point(t0, 0), Point(t0.AddMinutes(1), 0) }, 24, null, null);
            Expect(found, "all-zero header", Header(tab.BlockingTrendChart), "0 throughout");

            tab.UpdateBlockingTrendChart(new List<TrendPoint> { Point(t0, 0), Point(t0.AddMinutes(1), 3) }, 24, null, null);
            Expect(found, "non-zero header", Header(tab.BlockingTrendChart), string.Empty);
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>#8144: a window with no rows at all is not a window of zeros, so the card drops "0 throughout" when the chart goes empty.</summary>
    [Fact]
    public void AChartThatGoesFromZerosToNoRows_DropsZeroThroughoutFromItsCardHeader()
    {
        var t0 = DateTime.UtcNow.AddHours(-1);
        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            static string Header(WpfPlot chart) => ServerTab.CardOf(chart)!.HeaderContent is TextBlock t ? t.Text : string.Empty;
            var update = typeof(ServerTab).GetMethod("UpdateQueryDurationTrendChart", Instance)!;
            void Draw(List<QueryTrendPoint> data) => update.Invoke(tab, new object?[] { data, 24, null, null, new List<BaselineDiscontinuity>() });
            static QueryTrendPoint Point(DateTime t) => new() { CollectionTime = t, Value = 0 };

            Draw(new List<QueryTrendPoint> { Point(t0), Point(t0.AddMinutes(1)) });
            Expect(found, "all-zero header", Header(tab.QueryDurationTrendChart), "0 throughout");

            Draw(new List<QueryTrendPoint>());
            Expect(found, "empty-window header", Header(tab.QueryDurationTrendChart), string.Empty);
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>A chart with no rows draws only a baseline, which plots no point, so its card gets no mark.</summary>
    [Fact]
    public void AChartWithNoPoints_GetsNoZeroThroughoutMark()
    {
        var problems = WithTab(tab =>
        {
            var found = new List<string>();
            var update = typeof(ServerTab).GetMethod("UpdateCurrentWaitsDurationChart", Instance)!;
            update.Invoke(tab, new object?[] { new List<WaitingTaskTrendPoint>(), 24, null, null });
            var header = ServerTab.CardOf(tab.CurrentWaitsDurationChart)!.HeaderContent as TextBlock;
            Expect(found, "no-rows header", header?.Text, string.Empty);
            return found;
        });
        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    private static void Expect(List<string> found, string what, string? actual, string expected)
    {
        if (!string.Equals(actual ?? string.Empty, expected, StringComparison.Ordinal))
        {
            found.Add($"{what}: expected '{expected}', got '{actual}'");
        }
    }

    /// <summary>Builds the real server tab in a window on the shared STA thread, themed as Lite themes it, and runs <paramref name="body"/> on it.</summary>
    private static List<string> WithTab(Func<ServerTab, List<string>> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "ServerTabChartCards_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            return StaTestThread.Run(() => Run(duckDb, body));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    private static List<string> Run(DuckDbInitializer duckDb, Func<ServerTab, List<string>> body)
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
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "chart-cards-test", DisplayName = "chart-cards-test", IsEnabled = true };
            var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
            typeof(ServerTab).GetField("_suppressActiveQueriesAutoRefresh", Instance)!.SetValue(tab, true);
            var window = new Window { Content = tab, Width = 1536, Height = 912, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                return body(tab);
            }
            finally
            {
                window.Close();
            }
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    }
}
