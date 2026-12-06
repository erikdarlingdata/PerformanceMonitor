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
using System.Threading;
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
/// #10529: the PerfCast tab rendered on an STA thread from seeded projection output. The chart is read through its plottables, the
/// limits table and the assumptions through their item sources, and a level step choice through the query the tab's read is handed.
/// </summary>
public sealed class PerfCastTabRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private const string Basis = "80% of today's 8 CPUs";

    private static readonly PerfCastAssumption[] Assumptions =
    {
        new("weekly_shape", "The workload keeps its weekly shape over the lookahead."),
        new("measured_load_only", "The multiplier stops at the highest load the server has shown."),
    };

    private static CpuProjection Seed(
        PerfCastHeadroomState state, bool lowConfidence = false, bool bandMeasured = true, CpuLevelStep? step = null,
        string? quiet = null, string? noProjectionReason = null, int hours = 48)
    {
        var projected = Enumerable.Range(0, hours)
            .Select(i =>
            {
                double p95 = 40 + (i % 24);
                return new CpuProjectionHour(AsOf.AddHours(i), p95, p95 - 10, p95 - 5, p95 + 5, p95 - 10, p95 + 10);
            })
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", Basis),
            new PerfCastHeadroom(state, "queries", state == PerfCastHeadroomState.ReachedAtToday ? 1.0 : null, 1, null, "Headroom sentence for " + state + "."),
            Assumptions,
            lowConfidence,
            quiet);
        return new CpuProjection(noProjectionReason, 8, 4, 1, 63, projected, Array.Empty<CpuCountChange>(), null, step, null, summary, bandMeasured);
    }

    private static ViewerPerfCastRead Read(CpuProjection projection) => new(ViewerPerfCastRead.Data, null, projection);

    private static List<ScottPlot.IPlottable> Plottables(PerfCastTab tab) =>
        ((WpfPlot)tab.FindName("ProjectionChart")).Plot.GetPlottables().ToList();

    private static T Named<T>(PerfCastTab tab, string name) => (T)tab.FindName(name);

    [Fact]
    public void AMeasuredProjection_DrawsBothBands_TheProjectionAndTheLimitLine()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached)));

            var plottables = Plottables(tab);
            var bands = plottables.OfType<ScottPlot.Plottables.FillY>().ToList();
            Assert.Equal(2, bands.Count);
            Assert.Contains(bands, b => b.LegendText == "95% band");
            Assert.Contains(bands, b => b.LegendText == "80% band");
            Assert.Single(plottables.OfType<ScottPlot.Plottables.Scatter>());
            var limit = Assert.Single(plottables.OfType<ScottPlot.Plottables.HorizontalLine>());
            Assert.Equal(80.0, limit.Y);
            Assert.Equal("Limit: " + Basis, limit.LegendText);
            Assert.Equal(Visibility.Visible, Named<WpfPlot>(tab, "ProjectionChart").Visibility);
        });
    }

    [Fact]
    public void TheLimitsTable_HasOneRowPerSummary_AndAReachedTodayRowReadsAsACurrentProblem()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            var projection = Seed(PerfCastHeadroomState.ReachedAtToday);
            tab.Show(Read(projection));

            var rows = Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);
            var row = Assert.Single(rows);
            Assert.Equal("cpu: srv-a", row.Subject);
            Assert.Equal("52.5 percent of today's CPUs", row.TodayUse);
            Assert.Equal("80 percent of today's CPUs", row.Limit);
            Assert.Equal(Basis, row.Basis);
            Assert.Equal(projection.Summary.Headroom.Sentence, row.Headroom);
            Assert.True(row.IsCurrentProblem);
            Assert.Contains("current problem", row.State, StringComparison.Ordinal);
            Assert.Contains("current problem", Named<TextBlock>(tab, "StateLine").Text, StringComparison.Ordinal);

            /* A second resource's summary is a second row, in the order given, with no change to the table. */
            var storage = projection.Summary with
            {
                Subject = new PerfCastSubject("volume", "D:"),
                Limit = new PerfCastLimit("storage", 500, "GB", "the volume's size"),
                Headroom = projection.Summary.Headroom with { State = PerfCastHeadroomState.NotReached, Sentence = "Storage sentence." },
            };
            var two = PerfCastTab.LimitRows(new[] { projection.Summary, storage });
            Assert.Equal(new[] { "cpu: srv-a", "storage: D:" }, two.Select(r => r.Subject));
            Assert.False(two[1].IsCurrentProblem);
            Assert.Equal("500 GB", two[1].Limit);
        });
    }

    [Fact]
    public void TheAssumptions_AreTheReadersOwnSentences()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached)));

            var shown = Named<ItemsControl>(tab, "AssumptionsList").ItemsSource.Cast<PerfCastAssumption>().Select(a => a.Sentence);
            Assert.Equal(Assumptions.Select(a => a.Sentence), shown);
        });
    }

    [Fact]
    public void TheReadsOwnAssumptions_FollowTheEnginesInOrder()
    {
        StaTestThread.Run(() =>
        {
            /* An Azure SQL Database read in its vCores, with three load collections carrying no interval and no Batch Requests/sec view:
               all three of the read's own assumptions apply. */
            var cpuRead = new HeadroomCpuRead(
                Array.Empty<CpuHourSample>(), Array.Empty<CpuCountSample>(), Array.Empty<LoadHourSample>(), "vcore_count", 5, 3, true);
            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), cpuRead.ReadAssumptions()));

            var shown = Named<ItemsControl>(tab, "AssumptionsList").ItemsSource.Cast<PerfCastAssumption>().ToList();
            Assert.Equal(
                Assumptions.Select(a => a.Key).Concat(new[] { "cpu_count_source", "load_without_interval", "load_source_missing" }),
                shown.Select(a => a.Key));
            Assert.Equal(Assumptions.Select(a => a.Sentence), shown.Take(Assumptions.Length).Select(a => a.Sentence));
            Assert.Equal("On an Azure SQL Database the CPU count is the vcore_count its service objective gives it, not the schedulers it can see.", shown[2].Sentence);
            Assert.Equal("3 load collections carry no sample interval and are left out of Batch Requests/sec.", shown[3].Sentence);
            Assert.Equal("The store has no hourly Batch Requests/sec, so the queries multiplier is not offered.", shown[4].Sentence);

            /* A DTU-model objective names no vCores: the read's cpu_count_source sentence says no count applies. */
            var dtu = cpuRead with { CpuCountSource = null, LoadCollectionsWithoutInterval = 0, LoadSourceMissing = false };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), dtu.ReadAssumptions()));
            var last = Named<ItemsControl>(tab, "AssumptionsList").ItemsSource.Cast<PerfCastAssumption>().Last();
            Assert.Equal("cpu_count_source", last.Key);
            Assert.Equal("The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies.", last.Sentence);
        });
    }

    [Fact]
    public void EachSqlLimit_IsARowAfterTheCpuRow_WithItsState()
    {
        StaTestThread.Run(() =>
        {
            /* A worker thread sample at the max with tasks waiting crosses at today's queries, and the engine labels worker threads
               untested. 16 CPUs on 2 sockets of 8 cores, 12 cores needed, are inside SQL Server 2022 Standard's 24. */
            var request = new SqlLimitsRequest(
                new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), 16, 1, true, 12, null, null,
                new[] { new WorkerThreadSample(AsOf.AddHours(-1), 600, 512, WorkQueueCount: 5) },
                Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), 2, 8);
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(request), 1, 2, growthHolds: true);
            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), null,
                new ViewerPerfCastLimits(DarlingSqlLimitsReader.StatusOk, null, summaries)));

            var rows = Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);
            Assert.Equal(1 + summaries.Count, rows.Count);
            Assert.Equal("cpu: srv-a", rows[0].Subject);
            for (int i = 0; i < summaries.Count; i++)
            {
                var s = summaries[i];
                var row = rows[i + 1];
                Assert.Equal($"{s.Summary.Limit.Resource}: {s.Summary.Subject.Name}", row.Subject);
                Assert.Equal(PerfCastTab.StateWords(s.Summary.Headroom.State) + (s.Untested ? ", untested" : ""), row.State);
                Assert.Equal(s.Summary.Headroom.Sentence, row.Headroom);
            }

            var workers = rows[1 + summaries.ToList().FindIndex(s => s.Finding.Kind == SqlLimitKind.WorkerThreads)];
            Assert.Equal("reached today, a current problem, untested", workers.State);
            Assert.True(workers.IsCurrentProblem);
            Assert.Equal("600 threads", workers.TodayUse);
            Assert.Equal("512 threads", workers.Limit);
            var cores = rows[1 + summaries.ToList().FindIndex(s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject)];
            Assert.Equal("not reached", cores.State);
            Assert.False(cores.IsCurrentProblem);
        });
    }

    [Theory]
    [InlineData(DarlingSqlLimitsReader.StatusNotCollected, "not collected")]
    [InlineData(DarlingSqlLimitsReader.StatusUnavailable, "unavailable")]
    [InlineData(ViewerPerfCastLimits.Failed, "failed")]
    public void ALimitsReadWithNoFindings_IsOneRowWithTheReadsOwnWords(string status, string stateWords)
    {
        StaTestThread.Run(() =>
        {
            var message = "The limits read's own sentence for " + status + ".";
            var tab = new PerfCastTab();
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), null,
                new ViewerPerfCastLimits(status, message, Array.Empty<SqlLimitSummary>())));

            var rows = Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);
            Assert.Equal(2, rows.Count);
            Assert.Equal("cpu: srv-a", rows[0].Subject);
            Assert.Equal(PerfCastTab.SqlLimitsSubject, rows[1].Subject);
            Assert.Equal(stateWords, rows[1].State);
            Assert.Equal(message, rows[1].Headroom);
            Assert.False(rows[1].IsCurrentProblem);
        });
    }

    [Fact]
    public void PickingALevelStepChoice_RerunsTheProjectionWithThatChoice()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var queries = new List<ViewerPerfCastQuery>();
            var step = new CpuLevelStep(AsOf.AddDays(-10), null, 20, 45, LevelShiftChoice.Unresolved, "CPU stepped up 10 days ago.");
            tab.InitializeWith(
                new[] { new DarlingServer(5, "srv-a", "srv-a", true, null) },
                (query, _) =>
                {
                    queries.Add(query);
                    return Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached, lowConfidence: query.LevelShift == LevelShiftChoice.Unresolved,
                        step: step with { Treatment = query.LevelShift })));
                });

            await tab.LoadProjectionAsync();
            Assert.Equal(LevelShiftChoice.Unresolved, Assert.Single(queries).LevelShift);
            Assert.Equal(Visibility.Visible, Named<Border>(tab, "LevelStepPanel").Visibility);
            Assert.Equal(step.Sentence, Named<TextBlock>(tab, "LevelStepSentence").Text);
            Assert.Contains(Plottables(tab), p => p is ScottPlot.Plottables.HorizontalSpan s && s.LegendText.StartsWith("Level step", StringComparison.Ordinal));

            Named<RadioButton>(tab, "ExcludeChoice").IsChecked = true;
            await Task.Yield();
            Assert.Equal(2, queries.Count);
            Assert.Equal(LevelShiftChoice.Exclude, queries[1].LevelShift);
            Assert.True(Named<RadioButton>(tab, "ExcludeChoice").IsChecked);

            Named<RadioButton>(tab, "KeepBothChoice").IsChecked = true;
            await Task.Yield();
            Assert.Equal(3, queries.Count);
            Assert.Equal(LevelShiftChoice.KeepBoth, queries[2].LevelShift);
        });
    }

    [Fact]
    public void APickerChange_CancelsTheReadInFlight_AndOnlyTheNewReadIsDrawn()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab();
            var held = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            var tokens = new List<CancellationToken>();
            var queries = new List<ViewerPerfCastQuery>();
            tab.InitializeWith(
                new[] { new DarlingServer(5, "srv-a", "srv-a", true, null) },
                (query, token) =>
                {
                    tokens.Add(token);
                    queries.Add(query);
                    return tokens.Count == 1 ? held.Task : Task.FromResult(Read(Seed(PerfCastHeadroomState.NotReached)));
                });

            /* Read 1 starts and waits on the held hook. */
            var first = tab.LoadProjectionAsync();
            Assert.False(Assert.Single(tokens).IsCancellationRequested);

            /* A picker change starts read 2, which answers at once and is drawn. */
            Named<ComboBox>(tab, "LookaheadComboBox").SelectedIndex = 0;
            await Task.Yield();
            Assert.Equal(2, tokens.Count);
            Assert.Equal(PerfCastTab.LookaheadDays[0], queries[1].LookaheadDays);
            Assert.True(tokens[0].IsCancellationRequested, "read 1's token was not cancelled by the picker change");
            Assert.False(tokens[1].IsCancellationRequested);

            /* Read 1 is released after read 2 is drawn, with a different answer, and does not paint over it. */
            held.SetResult(Read(Seed(PerfCastHeadroomState.ReachedAtToday)));
            await first;

            Assert.Equal("Projection: Headroom sentence for NotReached.", Named<TextBlock>(tab, "StateLine").Text);
            Assert.Equal("not reached", Assert.Single((IReadOnlyList<PerfCastLimitRow>)Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource).State);
            Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.Scatter>());
        });
    }

    [Fact]
    public void ALevelStepOlderThanTheLookahead_IsMarkedAtTheLeftEdge_AndTheAxisSpansTheLookaheadEachSideOfNow()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            var chart = Named<WpfPlot>(tab, "ProjectionChart");

            /* 48 projected hours from AsOf: the lookahead ends at AsOf plus 48 hours, so the axis can start no earlier than AsOf minus 48
               hours. A step 20 days back, still running, starts before that and is drawn from the left edge to now. */
            var old = new CpuLevelStep(AsOf.AddDays(-20), null, 20, 45, LevelShiftChoice.SinceStep, "CPU stepped up 20 days ago.");
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached, step: old)));

            double left = AsOf.AddHours(-48).ToOADate();
            var limits = chart.Plot.Axes.GetLimits();
            Assert.Equal(left, limits.Left, 9);
            Assert.Equal(AsOf.AddHours(48).ToOADate(), limits.Right, 9);
            var span = Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.HorizontalSpan>());
            Assert.Equal(left, span.X1, 9);
            Assert.Equal(AsOf.ToOADate(), span.X2, 9);
            string started = ViewerTimeHelper.FormatForDisplay(old.StartUtc, ViewerTimeHelper.CurrentDisplayZone(), "yyyy-MM-dd");
            Assert.Equal("Level step, started " + started, span.LegendText);
            Assert.Equal(left, Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.VerticalLine>()).X, 9);

            /* A step a day back is inside that reach: the axis starts at the step's start and nothing marks the edge. */
            var recent = old with { StartUtc = AsOf.AddDays(-1) };
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached, step: recent)));

            limits = chart.Plot.Axes.GetLimits();
            Assert.Equal(AsOf.AddDays(-1).ToOADate(), limits.Left, 9);
            Assert.Equal(AsOf.AddHours(48).ToOADate(), limits.Right, 9);
            Assert.Equal("Level step", Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.HorizontalSpan>()).LegendText);
            Assert.Empty(Plottables(tab).OfType<ScottPlot.Plottables.VerticalLine>());

            /* A draw with no step scales to the projection again and keeps no step's axis. */
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached)));
            Assert.True(chart.Plot.Axes.GetLimits().Left > AsOf.AddHours(-12).ToOADate(), "a draw with no step kept the step's axis");
        });
    }

    [Fact]
    public void ALowConfidenceProjection_SaysSo_AndDrawsNoBandItDidNotMeasure()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached, lowConfidence: true, bandMeasured: false)));

            var line = Named<TextBlock>(tab, "LowConfidenceLine");
            Assert.Equal(Visibility.Visible, line.Visibility);
            Assert.StartsWith("Low confidence", line.Text, StringComparison.Ordinal);
            var plottables = Plottables(tab);
            Assert.Empty(plottables.OfType<ScottPlot.Plottables.FillY>());
            Assert.Single(plottables.OfType<ScottPlot.Plottables.Scatter>());
        });
    }

    [Fact]
    public void ANoDataAnswer_ShowsTheReadsReason_AndNoChart()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            const string reason = "No counted CPU hour in the lookback, so there is nothing to project from.";
            var projection = Seed(PerfCastHeadroomState.NoData, noProjectionReason: reason, hours: 0);
            tab.Show(Read(projection));

            AssertNoChart(tab, reason);
            Assert.Equal("Projection: " + projection.Summary.Headroom.Sentence, Named<TextBlock>(tab, "StateLine").Text);

            /* A read with no projection at all (no counted CPU hour, or an engine with no CPU samples) shows its message once. */
            const string unavailable = "No CPU sample in the 28-day window.";
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Unavailable, unavailable, null));
            AssertNoChart(tab, unavailable);
            Assert.Equal("", Named<TextBlock>(tab, "StateLine").Text);
            Assert.Empty((IReadOnlyList<PerfCastLimitRow>)Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);
        });
    }

    [Fact]
    public void AQuietAnswer_ShowsTheQuietSentence_AndNoChart()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            const string quiet = "CPU stays far under the limit at every growth offered.";
            tab.Show(Read(Seed(PerfCastHeadroomState.Quiet, quiet: quiet, hours: 0)));

            AssertNoChart(tab, null);
            Assert.Equal("Projection: " + quiet, Named<TextBlock>(tab, "StateLine").Text);
        });
    }

    [Fact]
    public void AnUntestedAnswer_ShowsTheHeadroomSentence_AndNoChart()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            var projection = Seed(PerfCastHeadroomState.Untested);
            tab.Show(Read(projection));

            AssertNoChart(tab, null);
            Assert.Equal("Projection: " + projection.Summary.Headroom.Sentence, Named<TextBlock>(tab, "StateLine").Text);
            Assert.Equal("untested", Assert.Single((IReadOnlyList<PerfCastLimitRow>)Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource).State);
        });
    }

    /// <summary>No chart is drawn or shown. The note under the state line shows <paramref name="message"/>, or nothing when it is null
    /// (the state line already carries the read's sentence).</summary>
    private static void AssertNoChart(PerfCastTab tab, string? message)
    {
        Assert.Equal(Visibility.Collapsed, Named<WpfPlot>(tab, "ProjectionChart").Visibility);
        Assert.Empty(Plottables(tab));
        var note = Named<TextBlock>(tab, "NoChartMessage");
        if (message is null)
        {
            Assert.Equal(Visibility.Collapsed, note.Visibility);
            return;
        }

        Assert.Equal(Visibility.Visible, note.Visibility);
        Assert.Equal(message, note.Text);
    }
}
