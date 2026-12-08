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
            var ordered = SqlLimitsJudge.Ordered(summaries).SelectMany(g => g.Ordered).ToList();
            for (int i = 0; i < ordered.Count; i++)
            {
                var s = ordered[i];
                var row = rows[i + 1];
                Assert.Equal($"{s.Summary.Limit.Resource}: {s.Summary.Subject.Name}", row.Subject);
                Assert.Equal(PerfCastTab.StateWords(s.Summary.Headroom.State) + (s.Untested ? ", untested" : ""), row.State);
                Assert.Equal(s.Summary.Headroom.Sentence, row.Headroom);
            }

            var workers = rows[1 + ordered.FindIndex(s => s.Finding.Kind == SqlLimitKind.WorkerThreads)];
            Assert.Equal("reached today, a current problem, untested", workers.State);
            Assert.True(workers.IsCurrentProblem);
            Assert.Equal("600 threads", workers.TodayUse);
            Assert.Equal("512 threads", workers.Limit);
            var cores = rows[1 + ordered.FindIndex(s => s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject)];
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

    private static readonly SqlServerEditionInfo Standard2022 = new(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)");

    private static SqlLimitsRequest LimitsRequest(IReadOnlyList<DatabaseFileSize>? files = null, IReadOnlyList<IdentityCapacityLink>? identity = null) =>
        new(Standard2022, null, 1, false, null, null, null, Array.Empty<WorkerThreadSample>(),
            files ?? Array.Empty<DatabaseFileSize>(), identity ?? Array.Empty<IdentityCapacityLink>(), null, null);

    private static IReadOnlyList<PerfCastLimitRow> ShowLimits(IReadOnlyList<SqlLimitSummary> summaries, string status = DarlingSqlLimitsReader.StatusOk, string? message = null)
    {
        var tab = new PerfCastTab();
        tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(PerfCastHeadroomState.NotReached), null,
            new ViewerPerfCastLimits(status, message, summaries)));
        return Assert.IsAssignableFrom<IReadOnlyList<PerfCastLimitRow>>(Named<DataGrid>(tab, "LimitsDataGrid").ItemsSource);
    }

    private static int RowOf(IReadOnlyList<PerfCastLimitRow> rows, IReadOnlyList<SqlLimitSummary> summaries, string findingSubject)
    {
        var s = summaries.First(x => x.Finding.Subject == findingSubject);
        var i = rows.ToList().FindIndex(r => r.Subject == $"{s.Summary.Limit.Resource}: {s.Summary.Subject.Name}" && r.Headroom == s.Summary.Headroom.Sentence);
        Assert.True(i > 0, findingSubject + " has no row");
        return i;
    }

    [Fact]
    public void ASqlLimitAmount_HasTheThousandsSeparator_AndAnUnknownUseIsNotMeasuredWithNoVerdict()
    {
        StaTestThread.Run(() =>
        {
            /* A data file of 10,240 MB of its 20,480 MB max size, and a file whose growth is disabled with no used space collected:
               the engine's sentences print N0, and the second file's use is not a reading (UseUnknown). */
            var files = new[]
            {
                new DatabaseFileSize("db1", "db1_fixed", IsLog: false, SizeMb: 100, MaxSizeMb: 0),
                new DatabaseFileSize("db2", "db2_data", IsLog: false, SizeMb: 10_240, MaxSizeMb: 20_480),
            };
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(LimitsRequest(files)), 1, 1, growthHolds: false);
            var rows = ShowLimits(summaries);

            var measured = rows[RowOf(rows, summaries, "db2 db2_data")];
            Assert.Equal("10,240 MB", measured.TodayUse);
            Assert.Equal("20,480 MB", measured.Limit);
            var unknownAt = RowOf(rows, summaries, "db1 db1_fixed");
            var unknown = rows[unknownAt];
            Assert.Equal("not measured", unknown.TodayUse);
            Assert.Equal("no data", unknown.State);
            Assert.False(unknown.IsCurrentProblem);
            Assert.True(unknownAt > RowOf(rows, summaries, "db2 db2_data"));
        });
    }

    [Fact]
    public void AFileWithheldAsAnotherDatabases_ShowsNoLimitAmount_AndAFileOfUnknownUseKeepsItsSize()
    {
        StaTestThread.Run(() =>
        {
            /* #11008: an Azure SQL Database whose files of app carry another guid than a server properties row with a later collection
               time: app's capped file and its file that cannot grow are withheld, so their limit is not known, while another database's
               file that cannot grow, with no used space collected, keeps its own size as its limit. */
            var azure = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlDatabase, null, "Business Critical", 5, "BC_DC_16", "app") with { FilesOfAnotherDatabase = true };
            var files = new[]
            {
                new DatabaseFileSize("app", "app_capped", IsLog: false, SizeMb: 20_480, MaxSizeMb: 20_480),
                new DatabaseFileSize("app", "app_full", IsLog: false, SizeMb: 8_000, MaxSizeMb: -1, UsedSizeMb: 8_000, GrowthDisabled: true),
                new DatabaseFileSize("other", "other_frozen", IsLog: false, SizeMb: 6_000, MaxSizeMb: -1, GrowthDisabled: true),
            };
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(LimitsRequest(files) with { Edition = azure }), 1, 1, growthHolds: false);
            var rows = ShowLimits(summaries);

            foreach (var subject in new[] { "app app_capped", "app app_full" })
            {
                var withheld = rows[RowOf(rows, summaries, subject)];
                Assert.Equal("not known", withheld.Limit);
                Assert.Equal("not known, because the file may be another database's", withheld.Basis);
                Assert.Equal("not measured", withheld.TodayUse);
                Assert.Equal("no data", withheld.State);
            }

            var frozen = rows[RowOf(rows, summaries, "other other_frozen")];
            Assert.Equal("6,000 MB", frozen.Limit);
            Assert.Equal("not measured", frozen.TodayUse);
        });
    }

    [Fact]
    public void CoresNeededInLogicalCpusOverACapInCores_AreNotInTheLimitsUnit_AndAFileOfUnknownUseIsNotMeasured()
    {
        StaTestThread.Run(() =>
        {
            /* #10651: a physical host of 8 sockets of 4 cores (Standard's cap 16 cores) with no logical CPU count, whose 20 logical CPUs
               needed do not convert to cores (UseUnknown), beside a file whose growth is disabled with no used space collected. */
            var request = LimitsRequest(new[] { new DatabaseFileSize("db1", "db1_fixed", IsLog: false, SizeMb: 100, MaxSizeMb: 0) }) with
            {
                CoresNeeded = 20,
                SocketCount = 8,
                CoresPerSocket = 4,
                VirtualMachineType = "NONE",
            };
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(request), 1, 1, growthHolds: false);
            Assert.True(summaries.Single(s => s.Finding.Subject == "cores needed").Finding.UseUnknown);
            var rows = ShowLimits(summaries);

            var cores = rows[RowOf(rows, summaries, "cores needed")];
            Assert.Equal("not in the limit's unit", cores.TodayUse);
            Assert.Equal("no data", cores.State);
            Assert.False(cores.IsCurrentProblem);
            Assert.Equal("not measured", rows[RowOf(rows, summaries, "db1 db1_fixed")].TodayUse);
        });
    }

    [Fact]
    public void CoresNeededOverTheLogicalCpusOfAVirtualMachineWithFewerThanItsSockets_SayTheSocketSizeIsNotKnown()
    {
        StaTestThread.Run(() =>
        {
            /* #10793: a virtual machine of 8 sockets showing 4 logical CPUs (Standard uses 4 sockets), whose need of 6 logical CPUs is over
               the 4 it shows. Its limit is in logical CPUs, the need's own unit, and is not known because the socket size is not. */
            var request = LimitsRequest() with
            {
                CpuCount = 4,
                CoresNeeded = 6,
                SocketCount = 8,
                CoresPerSocket = 4,
                VirtualMachineType = "HYPERVISOR",
            };
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(request), 1, 1, growthHolds: false);
            var finding = summaries.Single(s => s.Finding.Subject == "cores needed").Finding;
            Assert.True(finding.UseUnknown);
            Assert.Equal("logical CPUs", finding.Limit.Unit);
            var rows = ShowLimits(summaries);

            var cores = rows[RowOf(rows, summaries, "cores needed")];
            Assert.Equal("socket size not known", cores.TodayUse);
            Assert.Equal("no data", cores.State);
            Assert.False(cores.IsCurrentProblem);
        });
    }

    [Fact]
    public void SqlLimits_AreListedCrossedFirstThenNearestTheirLimit_UncappedInTheMcpSectionsOrder()
    {
        StaTestThread.Run(() =>
        {
            /* The engine lists identity columns in the order read. The tab lists them as get_headroom_projection does: the one at its
               limit first, then the nearest. Seven columns, more than the MCP section's five, are all rows. */
            var at = AsOf.AddHours(-1);
            var identity = new[] { 10d, 100d, 60d, 20d, 30d, 40d, 50d }
                .Select((pct, i) => new IdentityCapacityLink("db1", "dbo", "t" + i, "id", pct, AtLimit: pct >= 100, at, null))
                .ToList();
            var summaries = SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(LimitsRequest(identity: identity)), 1, 1, growthHolds: false);
            var rows = ShowLimits(summaries);

            var shown = rows.Skip(1).Where(r => r.Limit == "100 percent").Select(r => r.TodayUse).ToList();
            Assert.Equal(new[] { "100 percent", "60 percent", "50 percent", "40 percent", "30 percent", "20 percent", "10 percent" }, shown);
            Assert.True(rows[RowOf(rows, summaries, "db1.dbo.t1.id")].IsCurrentProblem);
        });
    }

    [Fact]
    public void AnOkLimitsReadWithNoFindings_IsOneRowSayingNoLimitWasFoundNear()
    {
        StaTestThread.Run(() =>
        {
            /* An edition read with no worker sample, file, buffer pool, database count, cores needed or identity column: the engine
               gives no finding. */
            var result = SqlLimitsEngine.Evaluate(LimitsRequest());
            Assert.Empty(result.Findings);
            var rows = ShowLimits(SqlLimitsSummaries.Map(result, 1, 1, growthHolds: false));

            Assert.Equal(2, rows.Count);
            Assert.Equal(PerfCastTab.SqlLimitsSubject, rows[1].Subject);
            Assert.Equal("no findings", rows[1].State);
            Assert.Equal("No SQL Server or edition limit was found near: the store's facts for this server gave no limit to check against.", rows[1].Headroom);
            Assert.False(rows[1].IsCurrentProblem);
        });
    }

    [Fact]
    public void AFailedLimitsRead_SaysTimedOutWhenTheReadTimedOut_ElseFailed()
    {
        StaTestThread.Run(() =>
        {
            foreach (var (failure, sentence) in new (Exception, string)[]
            {
                (new TimeoutException(), "The SQL Server and edition limits are not stated: the store read timed out after 30 s. The CPU projection is unaffected."),
                (new InvalidOperationException("store", new TimeoutException()), "The SQL Server and edition limits are not stated: the store read timed out after 30 s. The CPU projection is unaffected."),
                (new InvalidOperationException("store"), ViewerPerfCastLimits.FailedMessage),
            })
            {
                var limits = ViewerPerfCastLimits.FailedFor(failure, 30);
                var rows = ShowLimits(limits.Summaries, limits.Status, limits.Message);
                Assert.Equal(2, rows.Count);
                Assert.Equal("failed", rows[1].State);
                Assert.Equal(sentence, rows[1].Headroom);
            }
        });
    }

    [Theory]
    [InlineData(double.NaN)]
    [InlineData(double.PositiveInfinity)]
    [InlineData(0d)]
    [InlineData(10.5d)]
    public async Task AQueriesMultiplierTheMcpToolRefuses_IsRefusedBeforeAnyRead(double multiplier)
    {
        /* Port 1 has no store: a read would throw, so a refused answer shows none was tried. */
        await using var data = new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling");
        var read = await data.ReadPerfCastCpuAsync(new ViewerPerfCastQuery(
            new DarlingServer(5, "srv-a", "srv-a", true, null), AsOf, 28, 28, multiplier, LevelShiftChoice.Unresolved));

        Assert.Equal(ViewerPerfCastRead.Refused, read.Status);
        Assert.Null(read.Projection);
        Assert.StartsWith("Invalid queries multiplier", read.Message, StringComparison.Ordinal);
        Assert.EndsWith("Must be above 0 and at most 10.", read.Message, StringComparison.Ordinal);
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
            string started = ViewerTimeHelper.FormatForDisplay(old.StartUtc, tab.ChartZone(), "yyyy-MM-dd");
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
