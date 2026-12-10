/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the PerfCast tab rendered on an STA thread, for the #10612 review's follow-ups: a server change clears the last server's
/// result, a level step choice is not carried past a lookback change or a projection with no step, a use at the evaluated load is not
/// shown as today's, a use just under its limit does not print as the limit, and the assumptions list scrolls.
/// </summary>
public sealed class PerfCastTabFollowupRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static readonly DarlingServer ServerA = new(5, "srv-a", "srv-a", true, null);

    private static readonly DarlingServer ServerB = new(6, "srv-b", "srv-b", true, null);

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    private static CpuProjection Seed(PerfCastHeadroomState state, CpuLevelStep? step = null, IReadOnlyList<PerfCastAssumption>? assumptions = null)
    {
        var projected = Enumerable.Range(0, 48)
            .Select(i =>
            {
                double p95 = 40 + (i % 24);
                return new CpuProjectionHour(AsOf.AddHours(i), p95, p95 - 10, p95 - 5, p95 + 5, p95 - 10, p95 + 10);
            })
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(state, "queries", state == PerfCastHeadroomState.ReachedAtToday ? 1.0 : null, 1, null, "Headroom sentence for " + state + "."),
            assumptions ?? new[] { new PerfCastAssumption("weekly_shape", "The workload keeps its weekly shape over the lookahead.") },
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 63, projected, Array.Empty<CpuCountChange>(), null, step, null, summary, true);
    }

    private static ViewerPerfCastRead Read(CpuProjection projection) => new(ViewerPerfCastRead.Data, null, projection);

    private static T Named<T>(PerfCastTab tab, string name) => (T)tab.FindName(name);

    private static IReadOnlyList<PerfCastLimitRow> Rows(PerfCastTab tab) =>
        Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);

    private static SqlLimitsRequest LimitsRequest(IReadOnlyList<WorkerThreadSample>? workers = null, IReadOnlyList<DatabaseFileSize>? files = null) =>
        new(new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), null, 1, false, null, null, null,
            workers ?? Array.Empty<WorkerThreadSample>(), files ?? Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), null, null);

    private static void AssertNothingShown(PerfCastTab tab, string when)
    {
        Assert.True(Named<TextBlock>(tab, "StateLine").Text.Length == 0, "the state line still shows a result " + when);
        Assert.True(Named<TextBlock>(tab, "LastRefreshedIndicator").Text.Length == 0, "the refreshed stamp still shows " + when);
        Assert.Empty(Rows(tab));
        Assert.Empty(Assert.IsAssignableFrom<IEnumerable<PerfCastAssumption>>(Named<ItemsControl>(tab, "AssumptionsList").ItemsSource));
        Assert.Equal(Visibility.Collapsed, Named<WpfPlot>(tab, "ProjectionChart").Visibility);
        Assert.Empty(Named<WpfPlot>(tab, "ProjectionChart").Plot.GetPlottables());
    }

    [Fact]
    public void AServerChange_ShowsNoneOfTheLastServersResult_WhileTheNewReadRuns_OrAfterItFails()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var heldB = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.InitializeWith(
                new[] { ServerA, ServerB },
                (query, _) => query.Server.ServerId == ServerA.ServerId ? Task.FromResult(Read(Seed(PerfCastHeadroomState.ReachedAtToday))) : heldB.Task);

            await tab.LoadProjectionAsync();
            Assert.StartsWith("Projection:", Named<TextBlock>(tab, "StateLine").Text, StringComparison.Ordinal);
            Assert.StartsWith("Last refreshed", Named<TextBlock>(tab, "LastRefreshedIndicator").Text, StringComparison.Ordinal);
            Assert.Single(Rows(tab));

            var failed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.StatusChanged += s =>
            {
                if (s != PerfCastTab.LoadingStatus)
                {
                    failed.TrySetResult(s);
                }
            };

            /* B's read is held: nothing of A's shows under B's name while it runs. */
            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = ServerB;
            AssertNothingShown(tab, "while server B's read runs");

            /* B's read fails: still nothing of A's. */
            heldB.SetException(new InvalidOperationException("store read failed"));
            await failed.Task.WaitAsync(Wait);
            AssertNothingShown(tab, "after server B's read failed");
        });
    }

    [Fact]
    public void ALookbackChange_SendsAnUnresolvedLevelStepChoice()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var queries = new List<ViewerPerfCastQuery>();
            var step = new CpuLevelStep(AsOf.AddDays(-10), null, 20, 45, LevelShiftChoice.Unresolved, "CPU stepped up 10 days ago.");
            tab.InitializeWith(new[] { ServerA }, (query, _) =>
            {
                queries.Add(query);
                return Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached, step with { Treatment = query.LevelShift })));
            });

            await tab.LoadProjectionAsync();
            Named<RadioButton>(tab, "ExcludeChoice").IsChecked = true;
            await Task.Yield();
            Assert.Equal(LevelShiftChoice.Exclude, queries[^1].LevelShift);

            Named<ComboBox>(tab, "LookbackComboBox").SelectedIndex = 0;
            await Task.Yield();
            Assert.Equal(3, queries.Count);
            Assert.Equal(PerfCastTab.LookbackDays[0], queries[2].LookbackDays);
            Assert.Equal(LevelShiftChoice.Unresolved, queries[2].LevelShift);
        });
    }

    [Fact]
    public void ALookbackChange_HidesTheLastStepsControls_SoNoStaleChoiceCanSubmitWhileTheNewReadRuns()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var queries = new List<ViewerPerfCastQuery>();
            var step = new CpuLevelStep(AsOf.AddDays(-10), null, 20, 45, LevelShiftChoice.Unresolved, "CPU stepped up 10 days ago.");
            var held = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.InitializeWith(new[] { ServerA }, (query, _) =>
            {
                queries.Add(query);
                /* The first read answers, the lookback change's read is held. */
                return queries.Count == 1 ? Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached, step))) : held.Task;
            });

            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Visible, Named<Border>(tab, "LevelStepPanel").Visibility);

            Named<ComboBox>(tab, "LookbackComboBox").SelectedIndex = 0;
            await Task.Yield();
            Assert.Equal(2, queries.Count);

            /* While the new read runs, a click on the old step's choice sends nothing and does not cancel the new read. */
            Named<RadioButton>(tab, "KeepBothChoice").IsChecked = true;
            await Task.Yield();
            Assert.True(queries.Count == 2, $"a stale step choice submitted read {queries.Count} ({queries[^1].LevelShift}) while the new lookback's read ran");
            Assert.Equal(Visibility.Collapsed, Named<Border>(tab, "LevelStepPanel").Visibility);

            /* The new read shows its own step, and its controls again. */
            held.SetResult(Read(Seed(PerfCastHeadroomState.NotReached, step)));
            for (int i = 0; i < 50 && Named<Border>(tab, "LevelStepPanel").Visibility != Visibility.Visible; i++)
            {
                await Task.Delay(20);
            }

            Assert.Equal(Visibility.Visible, Named<Border>(tab, "LevelStepPanel").Visibility);
            Assert.Equal(LevelShiftChoice.Unresolved, queries[1].LevelShift);
        });
    }

    [Fact]
    public void AServerChange_ReplacesTheShellsRefreshedLine_WhileTheNewReadRuns()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var statuses = new List<string>();
            tab.StatusChanged += statuses.Add;
            var heldB = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.InitializeWith(
                new[] { ServerA, ServerB },
                (query, _) => query.Server.ServerId == ServerA.ServerId ? Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached))) : heldB.Task);

            await tab.LoadProjectionAsync();
            Assert.StartsWith("perfcast: refreshed", statuses[^1], StringComparison.Ordinal);

            /* B's read is held: neither the tab's stamp nor the shell's line says A's read is the one shown. */
            Named<ComboBox>(tab, "ServerComboBox").SelectedItem = ServerB;
            Assert.Equal("", Named<TextBlock>(tab, "LastRefreshedIndicator").Text);
            Assert.Equal(PerfCastTab.LoadingStatus, statuses[^1]);
            heldB.SetCanceled();
        });
    }

    [Fact]
    public void AProjectionWithNoLevelStep_SendsNoChoiceToTheNextRead()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var queries = new List<ViewerPerfCastQuery>();
            var step = new CpuLevelStep(AsOf.AddDays(-10), null, 20, 45, LevelShiftChoice.Unresolved, "CPU stepped up 10 days ago.");
            tab.InitializeWith(new[] { ServerA }, (query, _) =>
            {
                queries.Add(query);
                /* The first read finds a step, every later read none. */
                return Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached, queries.Count == 1 ? step : null)));
            });

            await tab.LoadProjectionAsync();
            Named<RadioButton>(tab, "ExcludeChoice").IsChecked = true;
            await Task.Yield();
            Assert.Equal(LevelShiftChoice.Exclude, queries[1].LevelShift);
            Assert.Equal(Visibility.Collapsed, Named<Border>(tab, "LevelStepPanel").Visibility);

            Named<ComboBox>(tab, "LookaheadComboBox").SelectedIndex = 0;
            await Task.Yield();
            Assert.Equal(3, queries.Count);
            Assert.Equal(LevelShiftChoice.Unresolved, queries[2].LevelShift);
        });
    }

    [Fact]
    public void AWorkerUseAtTwiceTheQueries_IsNotShownAsTodaysUse()
    {
        StaTestThread.Run(() =>
        {
            /* 300 of 600 workers, judged at an accepted 2x: the engine's use is the use at that load, 600. */
            var workers = new[] { new WorkerThreadSample(AsOf.AddHours(-1), 300, 600, 0) };
            var result = SqlLimitsEngine.Evaluate(LimitsRequest(workers) with { QueriesMultiplier = 2, QueriesCheckPassed = true });
            var summaries = SqlLimitsSummaries.Map(result, 2, 3, growthHolds: true);
            var worker = summaries.Single(s => s.Finding.Kind == SqlLimitKind.WorkerThreads);
            Assert.Equal(600, worker.Summary.TodayUse);

            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached) with { QueriesMultiplierApplied = 2 }, null,
                new ViewerPerfCastLimits(DarlingSqlLimitsReader.StatusOk, null, summaries)));

            var row = Rows(tab).Single(r => r.Headroom == worker.Summary.Headroom.Sentence);
            Assert.NotEqual("600 " + worker.Summary.Limit.Unit, row.TodayUse);
            Assert.Equal("600 " + worker.Summary.Limit.Unit + " at 2x queries", row.TodayUse);
        });
    }

    [Fact]
    public void AUseJustUnderItsLimit_DoesNotPrintAsTheLimit()
    {
        StaTestThread.Run(() =>
        {
            /* A 9,999.98 MB file under a 10,000 MB max size: one decimal would print both as 10,000 MB. */
            var files = new[] { new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 9_999.98, MaxSizeMb: 10_000) };
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(LimitsRequest(files: files)), 1, 1, growthHolds: false);
            var file = summaries.Single(s => s.Finding.Kind == SqlLimitKind.FileSize);

            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), null,
                new ViewerPerfCastLimits(DarlingSqlLimitsReader.StatusOk, null, summaries)));

            var row = Rows(tab).Single(r => r.Headroom == file.Summary.Headroom.Sentence);
            Assert.NotEqual(row.Limit, row.TodayUse);
            Assert.Equal("9,999.98 MB", row.TodayUse);
            Assert.Equal("10,000 MB", row.Limit);
        });
    }

    /// <summary>
    /// #10888: an Azure SQL Database size against a service objective read before the database now under that name was created shows its
    /// measured size and "not checked", never "not reached". The cores needed against that objective's family show "not measured" and
    /// "not checked", never the 12 cores counted from that objective's vCores (#10895).
    /// </summary>
    [Fact]
    public void ASizeAndCoresNeededAgainstADroppedDatabasesObjective_ShowNotChecked()
    {
        StaTestThread.Run(() =>
        {
            var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1024d * 1024d, MaxSizeMb: null) };
            var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlDatabase, null, "Business Critical", 5, "BC_DC_16", "app",
                ObjectiveOlderThanFiles: true, ObjectivePredatesDatabase: true);
            var request = new SqlLimitsRequest(edition, null, 1, true, 12, null, null, Array.Empty<WorkerThreadSample>(), files,
                Array.Empty<IdentityCapacityLink>());
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(request), 1, 1, growthHolds: true);
            var size = summaries.Single(s => s.Finding.Kind == SqlLimitKind.DatabaseSize);
            var cores = summaries.Single(s => s.Finding.Kind == SqlLimitKind.EditionCores && s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject);

            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), null,
                new ViewerPerfCastLimits(DarlingSqlLimitsReader.StatusOk, null, summaries)));

            var sizeRow = Rows(tab).Single(r => r.Headroom == size.Summary.Headroom.Sentence);
            Assert.Equal("1,048,576 MB", sizeRow.TodayUse);
            Assert.Equal("not checked", sizeRow.State);
            var coresRow = Rows(tab).Single(r => r.Headroom == cores.Summary.Headroom.Sentence);
            Assert.Equal("not measured", coresRow.TodayUse);
            Assert.Equal("not checked", coresRow.State);
            Assert.DoesNotContain(Rows(tab), r => r.TodayUse.Contains("12 cores", StringComparison.Ordinal));
        });
    }

    [Fact]
    public void AFullProjection_At1000By700_CanBringItsLastAssumptionIntoView()
    {
        StaTestThread.Run(() =>
        {
            var assumptions = Enumerable.Range(1, 12)
                .Select(i => new PerfCastAssumption("a" + i, $"Assumption {i}: the workload keeps the weekly shape it had over the lookback, and the multiplier stops at the highest load the server has shown."))
                .ToList();
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached, assumptions: assumptions)));
            tab.Measure(new Size(1000, 700));
            tab.Arrange(new Rect(0, 0, 1000, 700));
            tab.UpdateLayout();

            var scroller = Assert.IsType<ScrollViewer>(tab.FindName("AssumptionsScroller"));
            Assert.True(scroller.ScrollableHeight > 0, "twelve assumptions fit with no scrolling, so the test shows nothing");
            scroller.ScrollToEnd();
            tab.UpdateLayout();

            var list = Named<ItemsControl>(tab, "AssumptionsList");
            var last = Assert.IsAssignableFrom<FrameworkElement>(list.ItemContainerGenerator.ContainerFromIndex(assumptions.Count - 1));
            var bottom = last.TransformToAncestor(scroller).Transform(new Point(0, last.ActualHeight)).Y;
            Assert.True(bottom <= scroller.ViewportHeight + 0.5, $"the last assumption ends at {bottom} under a viewport of {scroller.ViewportHeight}");
        });
    }
}
