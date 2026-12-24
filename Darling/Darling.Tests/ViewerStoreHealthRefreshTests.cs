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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static PerformanceMonitor.Darling.Storage.DarlingStoreMaintenanceReadinessReader;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace Darling.Tests;

/// <summary>
/// #8819 and #8820: the Viewer's Store Health tab on a refresh. A refresh over rows already on screen keeps the grids and the summary lines readable and
/// says "Refreshing…" beside the button, one trigger runs one load (a trigger that queued behind a running load does not run the slow reads again), a
/// slow load writes a SlowLoad line, and the vacuum and analyze times read on the clock of the stamp beside them. The three reads are scripted through the
/// tab's test seams, so no store is needed.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerStoreHealthRefreshTests
{
    private static readonly DateTime Vacuumed = new(2026, 11, 15, 15, 13, 0, DateTimeKind.Utc);

    private static StoreTableHealthRow TableRow(string name, DateTime? vacuum = null) =>
        new(
            "collect", name, KindTable, 2_000_000_000, 1_999_999_900, 60, 40, 1234, 0, 0, 1_500_000_000, 0.8, 1, 1, null,
            500, 100, vacuum, null, null, null, false, null, false, 10, 5, null, 50.0, 1000.0, 0, null, 0, 0, 100, 10, 0, 0, null, 0, 0, 0,
            null, StatsSourceReset, 24, false, 0, 0, 0, null);

    private static StoreIndexHealthRow IndexRow(string index) =>
        new("collect", "store_things", KindTable, index, false, 1, 0, 1000, 1000, 0, 0.5, false, false, true, false, 0, false,
            null, StatsSourceReset, null, null, 0, "below_size_floor");

    private static StoreMaintenanceReadiness Readiness() =>
        new(true, "Safe", [], [], [], [], [], new DarlingStoreJobCrashReader.StoreJobCrashRead(true, null, []), true, 0, DateTime.UtcNow);

    /// <summary>The three scripted reads. Each holds until <see cref="Gate"/> is released when it is set, and counts its calls.</summary>
    private sealed class ScriptedReads
    {
        public int Tables;
        public int Indexes;
        public int Readiness;
        public TaskCompletionSource? Gate;
        public bool FailTables;

        /// <summary>The time every scripted tables and indexes answer says the store gave it: a fixed one, so the strip's text does not
        /// depend on when a test runs.</summary>
        public DateTime ReadAt = new(2026, 11, 15, 15, 0, 0, DateTimeKind.Utc);

        public void Wire(StoreHealthTab tab)
        {
            tab.TablesRead = async _ =>
            {
                Tables++;
                if (Gate is { } g) await g.Task;
                if (FailTables) throw new InvalidOperationException("scripted failure");
                return new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>([TableRow("store_things")], ReadAt);
            };
            tab.IndexesRead = async _ =>
            {
                Indexes++;
                if (Gate is { } g) await g.Task;
                return new StoreIndexHealth(
                    [IndexRow("ix_things")],
                    [new StoreIndexCoverageRow("collect", "parts", "ix_parts", true, 2, 2, 0, [], 0, [])],
                    ReadAtUtc: ReadAt);
            };
            tab.ReadinessRead = async () =>
            {
                Readiness++;
                if (Gate is { } g) await g.Task;
                return Readiness();
            };
        }
    }

    private static void RunTab(Func<StoreHealthTab, ScriptedReads, Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary
            {
                Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
            };
            app.Resources.MergedDictionaries.Add(added);
        }

        var tab = new StoreHealthTab();
        var reads = new ScriptedReads();
        reads.Wire(tab);
        var window = new Window { Content = tab, Width = 1600, Height = 900 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            await body(tab, reads);
        }
        finally
        {
            window.Close();
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    /// <summary>#8924: the tab over a store health cache whose three store reads count their calls, on a clock the test steps. The refresh
    /// the shell's timer runs every 30 seconds shows the held rows and sends the store only the maintenance check, the strip says when the
    /// store answered the rows on screen (not when the tab last refreshed), the Refresh button reads the store again, and so does a timer
    /// refresh once the lifetime has passed. The data source is never opened: the reads are scripted.</summary>
    [Fact]
    public void ATimerRefresh_ShowsTheHeldRows_SendsTheStoreNoTableOrIndexRead_AndTheStripSaysWhenTheyWereRead()
    {
        RunTab(async (tab, reads) =>
        {
            var now = new DateTime(2026, 11, 15, 15, 0, 0, DateTimeKind.Utc);
            int tables = 0, indexes = 0, coverage = 0;
            var held = new DarlingStoreTableHealthCache(
                () => now,
                (_, _) => { Interlocked.Increment(ref tables); return Task.FromResult(new List<StoreTableHealthRow> { TableRow("store_things") }); },
                (_, _) => { Interlocked.Increment(ref indexes); return Task.FromResult(new List<StoreIndexHealthRow> { IndexRow("ix_things") }); },
                (_, _) =>
                {
                    Interlocked.Increment(ref coverage);
                    return Task.FromResult(new List<StoreIndexCoverageRow> { new("collect", "parts", "ix_parts", true, 2, 2, 0, [], 0, []) });
                });
            await using var store = NpgsqlDataSource.Create("Host=127.0.0.1;Database=never_opened");
            tab.TablesRead = fresh => held.GetTablesAsync(store, fresh);
            tab.IndexesRead = fresh => ViewerDataService.ReadStoreIndexHealthAsync(held, store, fresh, CancellationToken.None);
            tab.FreshFor = TimeSpan.Zero;
            string ReadAt() => ", tables and indexes read " + ViewerTimeHelper.RefreshedStamp(now, ViewerTimeHelper.CurrentDisplayMode);

            await tab.RefreshAsync();
            Assert.Equal((1, 1, 1), (tables, indexes, coverage));
            Assert.Equal(1, reads.Readiness);
            var firstRead = ReadAt();
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.EndsWith(firstRead, tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            /* Two timer refreshes, two minutes on: the rows on screen are the held ones and the strip still gives the time the store answered them. */
            now = now.AddMinutes(2);
            await tab.RefreshAsync();
            await tab.RefreshAsync();
            Assert.Equal((1, 1, 1), (tables, indexes, coverage));
            Assert.Equal(3, reads.Readiness);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Single(tab.IndexesDataGrid.Items);
            Assert.Single(tab.CoverageDataGrid.Items);
            Assert.NotEqual(firstRead, ReadAt());
            Assert.EndsWith(firstRead, tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            /* The Refresh button asks for a new read of all three parts, and the strip moves to its time. */
            await tab.RefreshAsync(force: true);
            Assert.Equal((2, 2, 2), (tables, indexes, coverage));
            Assert.EndsWith(ReadAt(), tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            /* #9224: past the lifetime a timer refresh shows the held rows and their own read time while a new read runs behind it, and the
               refresh after that shows the new read. */
            var forcedRead = ReadAt();
            now = now + DarlingStoreTableHealthCache.Lifetime + TimeSpan.FromSeconds(1);
            await tab.RefreshAsync();
            Assert.EndsWith(forcedRead, tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            await held.WhenIdleAsync();
            Assert.Equal((3, 3, 3), (tables, indexes, coverage));
            await tab.RefreshAsync();
            Assert.Equal((3, 3, 3), (tables, indexes, coverage));
            Assert.EndsWith(ReadAt(), tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ARefreshOverFilledGrids_KeepsTheRowsAndTheSummaryLine_AndSaysRefreshing()
    {
        RunTab(async (tab, reads) =>
        {
            await tab.RefreshAsync(force: true);
            var tablesHeader = tab.HeaderText.Text;
            var indexesHeader = tab.IndexHeaderText.Text;
            var verdict = tab.ReadinessTextBlock.Text;
            Assert.DoesNotContain("Loading", tablesHeader, StringComparison.Ordinal);
            Assert.Equal(Visibility.Collapsed, tab.TablesMessage.Visibility);
            Assert.Equal(Visibility.Collapsed, tab.IndexesMessage.Visibility);
            Assert.Equal("All partitions have every index of their parent, and none is invalid.", tab.CoverageMessage.Text);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var refresh = tab.RefreshAsync(force: true);

            /* The reads are out and held: this is what a reader sees for the seconds the load takes. */
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Single(tab.IndexesDataGrid.Items);
            Assert.Single(tab.CoverageDataGrid.Items);
            Assert.Equal(Visibility.Collapsed, tab.TablesMessage.Visibility);
            Assert.Equal(Visibility.Collapsed, tab.IndexesMessage.Visibility);
            Assert.Equal("All partitions have every index of their parent, and none is invalid.", tab.CoverageMessage.Text);
            Assert.Equal(tablesHeader, tab.HeaderText.Text);
            Assert.Equal(indexesHeader, tab.IndexHeaderText.Text);
            Assert.Equal(verdict, tab.ReadinessTextBlock.Text);
            Assert.StartsWith("Refreshing… (last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            reads.Gate.SetResult();
            await refresh;
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void TheFirstLoad_ShowsTheLoadingText_BecauseNothingIsOnScreen()
    {
        RunTab(async (tab, reads) =>
        {
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var refresh = tab.RefreshAsync(force: true);

            Assert.Equal(Visibility.Visible, tab.TablesMessage.Visibility);
            Assert.Equal("Loading store tables…", tab.HeaderText.Text);
            Assert.Equal(Visibility.Visible, tab.IndexesMessage.Visibility);
            Assert.Equal(Visibility.Visible, tab.CoverageMessage.Visibility);
            Assert.Equal("Loading…", tab.LastRefreshedIndicator.Text);

            reads.Gate.SetResult();
            await refresh;
            Assert.Equal(Visibility.Collapsed, tab.TablesMessage.Visibility);
        });
    }

    [Fact]
    public void AFailedRefresh_DoesNotLeaveTheStripSayingRefreshing()
    {
        RunTab(async (tab, reads) =>
        {
            await tab.RefreshAsync(force: true);
            var stamp = tab.LastRefreshedIndicator.Text;
            Assert.Contains(", tables and indexes read ", stamp, StringComparison.Ordinal);
            reads.FailTables = true;

            await tab.RefreshAsync(force: true);

            /* #10091: the strip is not left saying "Refreshing". The table rows of the last good read stay, and it says so and when that read was. */
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Equal(
                "Tables are from the last good read, taken " + ViewerTimeHelper.RefreshedStamp(reads.ReadAt, ViewerTimeHelper.CurrentDisplayMode) + ". The live read failed.",
                tab.LastRefreshedIndicator.Text);
        });
    }

    [Fact]
    public void ATriggerQueuedBehindARunningLoad_DoesNotRunTheReadsAgainWhenItEnds()
    {
        RunTab(async (tab, reads) =>
        {
            /* The shell's path: a timer tick that lands while a load runs asks the running loop to go round once more. */
            var lanes = new ViewerRefreshLanes();
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var first = lanes.RunLaneAsync(() => false, tab.RefreshAsync);
            await lanes.RunLaneAsync(() => false, tab.RefreshAsync);
            reads.Gate.SetResult();
            await first;

            Assert.Equal(1, reads.Tables);
            Assert.Equal(1, reads.Indexes);
            Assert.Equal(1, reads.Readiness);
        });
    }

    [Fact]
    public void ARefreshButtonClickDuringALoad_StartsNoSecondLoad()
    {
        RunTab(async (tab, reads) =>
        {
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var first = tab.RefreshAsync(force: true);
            await tab.RefreshAsync(force: true);
            reads.Gate.SetResult();
            await first;

            Assert.Equal(1, reads.Tables);
        });
    }

    [Fact]
    public void ARefreshAfterTheFreshnessWindow_LoadsAgain_AndTheRefreshButtonAlwaysDoes()
    {
        RunTab(async (tab, reads) =>
        {
            await tab.RefreshAsync();
            Assert.Equal(1, reads.Tables);

            await tab.RefreshAsync();
            Assert.Equal(1, reads.Tables);

            await tab.RefreshAsync(force: true);
            Assert.Equal(2, reads.Tables);

            tab.FreshFor = TimeSpan.Zero;
            await tab.RefreshAsync();
            Assert.Equal(3, reads.Tables);
        });
    }

    [Fact]
    public void ATabPick_SaysRefreshingAtOnce_WhenTheLoadIsDue_AndNothingWhenTheLastLoadIsFresh()
    {
        RunTab(async (tab, reads) =>
        {
            await tab.RefreshAsync(force: true);
            var stamp = tab.LastRefreshedIndicator.Text;

            tab.ShowRefreshPending();
            Assert.Equal(stamp, tab.LastRefreshedIndicator.Text);

            tab.FreshFor = TimeSpan.Zero;
            tab.ShowRefreshPending();
            Assert.StartsWith("Refreshing… (last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Equal(1, reads.Tables);
        });
    }

    /// <summary>#8950: the autovacuum settings line under the header. The scripted settings read answers five minutes before the tables read,
    /// so the strip gives the older of the two answers. A read past its limit leaves the line saying so and the tables still show, any other
    /// failure says it failed, and with no settings read at all the line stays hidden.</summary>
    [Fact]
    public void TheAutovacuumSettingsLine_ShowsTheSettings_SaysWhenTheyWereLeftOut_AndStaysHiddenWithNoRead()
    {
        RunTab(async (tab, reads) =>
        {
            await tab.RefreshAsync(force: true);
            Assert.Equal(Visibility.Collapsed, tab.AutovacuumSettingsTextBlock.Visibility);
            Assert.Equal("", tab.AutovacuumSettingsTextBlock.Text);

            var settings = Settings(true, 3, 1, 60, -1, 200, 2, 0, -1, 65536, 20, 8192, 4, 1);
            var settingsAt = reads.ReadAt.AddMinutes(-5);
            var calls = new List<bool>();
            Exception? failure = null;
            tab.AutovacuumSettingsRead = fresh =>
            {
                calls.Add(fresh);
                return failure is { } ex
                    ? Task.FromException<StoreHealthRead<StoreAutovacuumSettings>>(ex)
                    : Task.FromResult(new StoreHealthRead<StoreAutovacuumSettings>(settings, settingsAt));
            };

            await tab.RefreshAsync(force: true);
            Assert.Equal([true], calls);
            Assert.Equal(Visibility.Visible, tab.AutovacuumSettingsTextBlock.Visibility);
            Assert.Equal(StoreHealthRows.AutovacuumSettingsShortText(settings), tab.AutovacuumSettingsTextBlock.Text);
            Assert.EndsWith(
                ", tables and indexes read " + ViewerTimeHelper.RefreshedStamp(settingsAt, ViewerTimeHelper.CurrentDisplayMode),
                tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            failure = new StoreTableHealthTimeoutException(new TimeoutException());
            await tab.RefreshAsync(force: true);
            Assert.Equal(Visibility.Visible, tab.AutovacuumSettingsTextBlock.Visibility);
            Assert.Equal("The autovacuum settings were left out. " + failure.Message, tab.AutovacuumSettingsTextBlock.Text);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.EndsWith(
                ", tables and indexes read " + ViewerTimeHelper.RefreshedStamp(reads.ReadAt, ViewerTimeHelper.CurrentDisplayMode),
                tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);

            failure = new InvalidOperationException("scripted settings failure");
            await tab.RefreshAsync(force: true);
            Assert.Equal("The store autovacuum settings did not load.", tab.AutovacuumSettingsTextBlock.Text);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Equal(3, calls.Count);
        });
    }

    /// <summary>#8950: the grid keeps the reader's order, which puts the tables behind on autovacuum first, and flags them.</summary>
    [Fact]
    public void TheTablesBehindOnAutovacuum_ComeFirstInTheGrid_AndAreFlagged()
    {
        RunTab(async (tab, reads) =>
        {
            tab.TablesRead = _ => Task.FromResult(new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>(
                [
                    TableRow("behind") with { Behind = true, BehindHours = 30, RelationsPastTrigger = 1 },
                    TableRow("cancelled") with { AutovacuumCancels = 3 },
                    TableRow("quiet"),
                ],
                reads.ReadAt));

            await tab.RefreshAsync(force: true);

            var rows = new List<StoreTableRow>();
            foreach (var item in tab.TablesDataGrid.Items)
            {
                rows.Add((StoreTableRow)item);
            }

            Assert.Equal(["collect.behind", "collect.cancelled", "collect.quiet"], rows.ConvertAll(r => r.Table));
            Assert.Equal("Behind on autovacuum", rows[0].Flag);
            Assert.Equal("Behind, no vacuum in 30 h", rows[0].Behind);
            Assert.Equal("Autovacuum cancelled repeatedly", rows[1].Flag);
            Assert.Equal("No", rows[2].Behind);
            Assert.Contains("1 table behind on autovacuum", tab.HeaderText.Text, StringComparison.Ordinal);
            Assert.Contains("1 table with autovacuum cancelled 2 or more times in 24 hours", tab.HeaderText.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ASlowLoad_WritesASlowLoadLine_NamingTheThreeReads()
    {
        var lines = new List<string>();
        RunTab(async (tab, reads) =>
        {
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 0;

            tab.BeginFirstOpen();
            tab.FirstOpenRefreshStarted();
            await tab.RefreshAsync();
            await tab.RefreshAsync(force: true);
        });

        Assert.Equal(2, lines.Count);
        Assert.Contains("first open > Store Health", lines[0], StringComparison.Ordinal);
        Assert.DoesNotContain("first open", lines[1], StringComparison.Ordinal);
        foreach (var line in lines)
        {
            Assert.Contains("slow load: ", line, StringComparison.Ordinal);
            Assert.Contains("Store Health", line, StringComparison.Ordinal);
            Assert.Contains("store tables read ", line, StringComparison.Ordinal);
            Assert.Contains("store indexes read ", line, StringComparison.Ordinal);
            Assert.Contains("store maintenance check ", line, StringComparison.Ordinal);
        }
    }

    /// <summary>#9364: the slow-load line says how many relations each read sized and whether the read was taken for this open (stamped after the
    /// call began) or held from earlier (stamped before it, so the line gives its age). The maintenance check carries no such facts and keeps its text.</summary>
    [Fact]
    public void ASlowLoad_NamesTheRelationsEachReadSized_AndWhetherTheyWereMeasuredLiveOrHeld()
    {
        var lines = new List<string>();
        RunTab(async (tab, reads) =>
        {
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 0;
            tab.TablesRead = _ => Task.FromResult(new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>(
                [TableRow("a"), TableRow("b"), TableRow("c")], DateTime.UtcNow.AddSeconds(1)));
            tab.IndexesRead = _ => Task.FromResult(new StoreIndexHealth([IndexRow("ix_things")], [], ReadAtUtc: DateTime.UtcNow.AddSeconds(-130)));
            tab.ReadinessRead = () => Task.FromResult(Readiness());

            await tab.RefreshAsync(force: true);
        });

        var line = Assert.Single(lines);
        Assert.Matches(@"store tables read \d+ ms \(sized 3 relations, measured live\)", line);
        Assert.Matches(@"store indexes read \d+ ms \(sized 1 relation, from the held measurement taken 2 min \d+ s ago\)", line);
        Assert.Matches(@"store maintenance check \d+ ms(?! \()", line);
    }

    [Fact]
    public void AQuickLoad_WritesNoSlowLoadLine()
    {
        var lines = new List<string>();
        RunTab(async (tab, reads) =>
        {
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 600_000;
            await tab.RefreshAsync(force: true);
        });

        Assert.Empty(lines);
    }

    [Theory]
    [InlineData(TimeDisplayMode.ServerTime)]
    [InlineData(TimeDisplayMode.UTC)]
    [InlineData(TimeDisplayMode.LocalTime)]
    public void TheVacuumAndAnalyzeTimes_AreOnTheClockOfTheRefreshStamp_WithTheirZone(TimeDisplayMode mode)
    {
        var previous = ViewerTimeHelper.CurrentDisplayMode;
        ViewerTimeHelper.CurrentDisplayMode = mode;
        try
        {
            var row = StoreHealthRows.Table(TableRow("store_things", Vacuumed) with { LastAnalyze = Vacuumed });

            var expected = ViewerTimeHelper.FormatFleetWide(Vacuumed, "yyyy-MM-dd HH:mm", mode);
            Assert.Equal(expected, row.LastVacuum);
            Assert.Equal(expected, row.LastAnalyze);
            var stampZone = ViewerTimeHelper.RefreshedStamp(Vacuumed, mode);
            Assert.EndsWith(stampZone[(stampZone.IndexOf(' ') + 1)..], row.LastVacuum, StringComparison.Ordinal);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = previous;
        }
    }

    [Fact]
    public void TheVacuumTime_InServerTimeMode_ReadsUtcWithItsLabel_AndATableNeverVacuumedShowsNothing()
    {
        var previous = ViewerTimeHelper.CurrentDisplayMode;
        ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
        try
        {
            Assert.Equal("2026-11-15 15:13 UTC", StoreHealthRows.Table(TableRow("store_things", Vacuumed)).LastVacuum);
            Assert.Equal("", StoreHealthRows.Table(TableRow("store_things")).LastVacuum);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = previous;
        }
    }

    /* #9374: the first open from the store's last measured sizes. */

    private static readonly DateTime SizesMeasured = new(2026, 11, 14, 9, 30, 0, DateTimeKind.Utc);

    private static string MeasuredStamp() => ViewerTimeHelper.RefreshedStamp(SizesMeasured, ViewerTimeHelper.CurrentDisplayMode);

    /// <summary>The store's last measured sizes as the data service answers them: two tables (the live read answers one). There are no index rows.</summary>
    private static StoreLastSizesHealth LastSizes(ScriptedReads reads) =>
        new(
            new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>([TableRow("store_things"), TableRow("old_things")], reads.ReadAt),
            SizesMeasured);

    private static async Task UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 300 && !condition(); i++)
        {
            await Task.Delay(10);
        }

        Assert.True(condition());
    }

    [Fact]
    public void TheFirstOpen_ShowsTheLastMeasuredSizesAtOnce_ThenSwapsInTheLiveRows_KeepingTheSelection()
    {
        RunTab(async (tab, reads) =>
        {
            var lastCalls = 0;
            tab.LastSizesRead = () => { lastCalls++; return Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads)); };
            tab.UtcNow = () => SizesMeasured.AddMinutes(12);
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var refresh = tab.RefreshAsync();
            await UntilAsync(() => tab.TablesDataGrid.Items.Count == 2);

            /* The live read is held at its gate: what is on screen is the store's last measurement, and the strip says so. */
            Assert.Equal(1, lastCalls);
            Assert.Empty(tab.IndexesDataGrid.Items);
            Assert.Equal(
                "Sizes are from the store's last measurement, taken " + MeasuredStamp() + ", 12 min ago. A live read is running…",
                tab.LastRefreshedIndicator.Text);
            var before = tab.TablesDataGrid.Items.Cast<StoreTableRow>().First(r => r.Table.Contains("store_things", StringComparison.Ordinal));
            tab.TablesDataGrid.SelectedItem = before;

            reads.Gate.SetResult();
            await refresh;

            Assert.Equal(1, reads.Tables);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("last measurement", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.Equal("ix_things", ((StoreIndexRow)tab.IndexesDataGrid.Items[0]).Index);
            Assert.Equal(1, lastCalls);
            /* The live rows are new objects, and the table that was selected is still the selected one. */
            var after = Assert.IsType<StoreTableRow>(tab.TablesDataGrid.SelectedItem);
            Assert.Equal(before.Table, after.Table);
            Assert.NotSame(before, after);
        });
    }

    /* #10112: the first open paints the tables and the indexes from the store's last measurement and sizes nothing live before that. */

    /// <summary>The store's last measured sizes with the index half: two tables and two indexes (the live reads answer one of each).</summary>
    private static StoreLastSizesHealth LastSizesWithIndexes(ScriptedReads reads) =>
        LastSizes(reads) with
        {
            Indexes = new StoreIndexHealth(
                [IndexRow("ix_saved_a"), IndexRow("ix_saved_b")],
                [new StoreIndexCoverageRow("collect", "parts", "ix_parts", true, 2, 2, 0, [], 0, [])],
                ReadAtUtc: reads.ReadAt),
        };

    private static string[] IndexNames(StoreHealthTab tab) => [.. tab.IndexesDataGrid.Items.Cast<StoreIndexRow>().Select(r => r.Index).Order(StringComparer.Ordinal)];

    /// <summary>Saved measurement present: no live read is called while the saved read is out, both grids paint from it, the live reads are
    /// then called once each, and their rows replace the saved ones.</summary>
    [Fact]
    public void AFirstOpen_WithASavedMeasurement_CallsNoLiveReadBeforeThePaint_ThenTheLivePassReplacesBothGrids()
    {
        RunTab(async (tab, reads) =>
        {
            var lastRelease = new TaskCompletionSource<StoreLastSizesHealth?>(TaskCreationOptions.RunContinuationsAsynchronously);
            var lastCalls = 0;
            (int Tables, int Indexes)? liveCallsAtThePaint = null;
            tab.LastSizesRead = async () =>
            {
                lastCalls++;
                var answer = await lastRelease.Task;
                liveCallsAtThePaint = (reads.Tables, reads.Indexes);
                return answer;
            };
            tab.UtcNow = () => SizesMeasured.AddMinutes(150);
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var refresh = tab.RefreshAsync();

            /* The saved read is out and the maintenance check runs beside it. Nothing is sized live. */
            Assert.Equal((1, 1), (lastCalls, reads.Readiness));
            Assert.Equal((0, 0), (reads.Tables, reads.Indexes));
            Assert.Equal("Loading store tables…", tab.HeaderText.Text);
            Assert.Equal("Loading store indexes…", tab.IndexHeaderText.Text);

            lastRelease.SetResult(LastSizesWithIndexes(reads));
            await UntilAsync(() => tab.TablesDataGrid.Items.Count == 2 && tab.IndexesDataGrid.Items.Count == 2);

            Assert.Equal((0, 0), liveCallsAtThePaint);
            Assert.Equal(["ix_saved_a", "ix_saved_b"], IndexNames(tab));
            Assert.Single(tab.CoverageDataGrid.Items);
            Assert.Equal(
                "Sizes are from the store's last measurement, taken " + MeasuredStamp() + ", 2 h 30 min ago. A live read is running…",
                tab.LastRefreshedIndicator.Text);

            /* The live pass follows the paint, once, and is held at its gate. */
            await UntilAsync(() => reads.Tables == 1 && reads.Indexes == 1);
            Assert.False(refresh.IsCompleted);

            reads.Gate.SetResult();
            await refresh;

            Assert.Equal((1, 1, 1), (reads.Tables, reads.Indexes, lastCalls));
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Equal(["ix_things"], IndexNames(tab));
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.Contains(", tables and indexes read ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("last measurement", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    /// <summary>#10112: the index rows of the first open carry no estimate and say it is read after the first open. The live index read that follows
    /// replaces them, and the estimate shows.</summary>
    [Fact]
    public void AFirstOpen_ShowsTheEstimatePendingNote_ThenTheLiveIndexReadFillsTheEstimate()
    {
        RunTab(async (tab, reads) =>
        {
            var pending = IndexRow("ix_things") with { EstimateSkippedReason = EstimatePendingReason };
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(
                LastSizes(reads) with { Indexes = new StoreIndexHealth([pending], [], ReadAtUtc: reads.ReadAt) });
            var liveGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.IndexesRead = async _ =>
            {
                await liveGate.Task;
                return new StoreIndexHealth(
                    [IndexRow("ix_things") with
                    {
                        EstimatedReclaimableBytes = 4096, EstimatedBloatShare = 0.25, EstimateIndexesUsable = 1, EstimateSkippedReason = null, EstimatedBasisBytes = 16384,
                    }],
                    [],
                    ReadAtUtc: reads.ReadAt);
            };

            var refresh = tab.RefreshAsync();
            await UntilAsync(() => tab.IndexesDataGrid.Items.Count == 1);
            Assert.Equal(EstimatePendingReason, ((StoreIndexRow)tab.IndexesDataGrid.Items[0]).Reclaimable);

            liveGate.SetResult();
            await refresh;

            var live = Assert.IsType<StoreIndexRow>(Assert.Single(tab.IndexesDataGrid.Items));
            Assert.NotEqual(EstimatePendingReason, live.Reclaimable);
            Assert.NotNull(live.ReclaimableSort);
        });
    }

    /// <summary>Saved measurement absent: the live reads wait for the saved read's answer, then run once each on the first open's clock.</summary>
    [Fact]
    public void AFirstOpen_WithNoSavedMeasurement_ReadsLiveOnceAfterTheAnswer_OnTheFirstOpensClock()
    {
        RunTab(async (tab, reads) =>
        {
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 0;
            var lastRelease = new TaskCompletionSource<StoreLastSizesHealth?>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.LastSizesRead = () => lastRelease.Task;

            var refresh = tab.RefreshAsync();
            Assert.Equal((0, 0), (reads.Tables, reads.Indexes));

            lastRelease.SetResult(null);
            await refresh;

            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
            var line = Assert.Single(lines);
            Assert.Contains("store tables read", line, StringComparison.Ordinal);
            Assert.Contains("store indexes read", line, StringComparison.Ordinal);
            Assert.DoesNotContain(StoreHealthTab.LiveSizesSurface, line, StringComparison.Ordinal);
        });
    }

    /// <summary>The first open's clock ends at the saved paint: its slow-load line holds the saved read and the maintenance check and no
    /// live read, and the live pass writes its own line under its own name.</summary>
    [Fact]
    public void AFirstOpen_WithASavedMeasurement_EndsItsClockAtThePaint_AndTheLivePassLogsUnderItsOwnName()
    {
        RunTab(async (tab, reads) =>
        {
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 0;
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            var liveGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.TablesRead = async _ =>
            {
                reads.Tables++;
                await liveGate.Task;
                return new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>([TableRow("store_things")], reads.ReadAt);
            };

            var refresh = tab.RefreshAsync();
            await UntilAsync(() => lines.Count == 1);

            /* The live tables read is still out at its gate, and the first open's line is already written. */
            Assert.Equal(1, reads.Tables);
            Assert.False(refresh.IsCompleted);
            Assert.Contains("store last sizes read", lines[0], StringComparison.Ordinal);
            Assert.Contains("store maintenance check", lines[0], StringComparison.Ordinal);
            Assert.DoesNotContain("store tables read", lines[0], StringComparison.Ordinal);
            Assert.DoesNotContain("store indexes read", lines[0], StringComparison.Ordinal);
            Assert.DoesNotContain(StoreHealthTab.LiveSizesSurface, lines[0], StringComparison.Ordinal);

            liveGate.SetResult();
            await refresh;

            Assert.Equal(2, lines.Count);
            Assert.Contains(StoreHealthTab.LiveSizesSurface, lines[1], StringComparison.Ordinal);
            Assert.Contains("store tables read", lines[1], StringComparison.Ordinal);
            Assert.Contains("store indexes read", lines[1], StringComparison.Ordinal);
        });
    }

    /// <summary>The Refresh button on a tab with nothing on screen sizes live and never reads the saved measurement.</summary>
    [Fact]
    public void TheRefreshButton_WithNothingOnScreen_SizesLive_AndNeverReadsTheSavedMeasurement()
    {
        RunTab(async (tab, reads) =>
        {
            var lastCalls = 0;
            tab.LastSizesRead = () => { lastCalls++; return Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads)); };

            await tab.RefreshAsync(force: true);

            Assert.Equal(0, lastCalls);
            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
            Assert.Equal(["ix_things"], IndexNames(tab));
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    /// <summary>The strip gives the measurement's age, fresh or stale, while the saved rows are on screen.</summary>
    [Theory]
    [InlineData(120, "2 h 0 min")]
    [InlineData(150, "2 h 30 min")]
    [InlineData(3065, "2 d 3 h")]
    public void TheStrip_SaysHowOldTheSavedMeasurementIs_FreshOrStale(int minutesOld, string age)
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(minutesOld);
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var refresh = tab.RefreshAsync();
            await UntilAsync(() => tab.IndexesDataGrid.Items.Count == 2);

            Assert.Contains(MeasuredStamp(), tab.LastRefreshedIndicator.Text);
            Assert.Contains(age + " ago", tab.LastRefreshedIndicator.Text);
            Assert.Contains("live read", tab.LastRefreshedIndicator.Text);

            reads.Gate.SetResult();
            await refresh;
        });
    }

    /// <summary>A live indexes read that fails after the saved paint leaves the saved index rows and the strip's text.</summary>
    [Fact]
    public void AFailedLiveIndexesRead_KeepsTheSavedIndexRows_AndTheStripStillNamesTheMeasurement()
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(150);
            tab.IndexesRead = _ => { reads.Indexes++; return Task.FromException<StoreIndexHealth>(new InvalidOperationException("scripted failure")); };

            await tab.RefreshAsync();

            Assert.Equal(1, reads.Indexes);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.Equal(["ix_saved_a", "ix_saved_b"], IndexNames(tab));
            Assert.Equal(
                "Sizes are from the store's last measurement, taken " + MeasuredStamp() + ", 2 h 30 min ago. The live read failed.",
                tab.LastRefreshedIndicator.Text);
        });
    }

    /// <summary>#9374: the first open reads the indexes once, and the tables rows from the last sizes show while the indexes read is still running.</summary>
    [Fact]
    public void TheFirstOpen_ReadsTheIndexesOnce_AndShowsTheLastSizesTablesWithoutWaitingForThem()
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads));
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var refresh = tab.RefreshAsync();
            await UntilAsync(() => tab.TablesDataGrid.Items.Count == 2);

            /* The live indexes read is held: the tables show their last sizes, and the indexes grid waits for the one read of them. */
            Assert.Equal(1, reads.Indexes);
            Assert.Empty(tab.IndexesDataGrid.Items);

            reads.Gate.SetResult();
            await refresh;

            Assert.Equal(1, reads.Indexes);
            Assert.Equal("ix_things", ((StoreIndexRow)tab.IndexesDataGrid.Items[0]).Index);
        });
    }

    [Fact]
    public void TheFirstOpen_WithNoLastSizes_RunsOneLiveRead_AsItAlwaysDid()
    {
        RunTab(async (tab, reads) =>
        {
            var lastCalls = 0;
            tab.LastSizesRead = () => { lastCalls++; return Task.FromResult<StoreLastSizesHealth?>(null); };

            await tab.RefreshAsync();

            Assert.Equal(1, lastCalls);
            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ARefreshClickedDuringTheLiveRead_StartsNoSecondRead_AndTheLiveRowsLand()
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads));
            reads.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var refresh = tab.RefreshAsync();
            await UntilAsync(() => tab.TablesDataGrid.Items.Count == 2 && reads.Tables == 1);

            /* The running refresh answers the click, so the last measured rows are not replaced by a stale live read. */
            await tab.RefreshAsync(force: true);
            Assert.Equal(1, reads.Tables);

            reads.Gate.SetResult();
            await refresh;
            Assert.Equal(1, reads.Tables);
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void AFailedLiveRead_KeepsTheLastMeasuredRowsAndText_ReportsTheFailure_AndALaterRefreshReplacesThem()
    {
        RunTab(async (tab, reads) =>
        {
            var status = new List<string>();
            tab.StatusChanged += status.Add;
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(12);
            tab.FreshFor = TimeSpan.Zero;
            reads.FailTables = true;

            await tab.RefreshAsync();

            Assert.Equal(2, tab.TablesDataGrid.Items.Count);
            Assert.Equal(
                "Sizes are from the store's last measurement, taken " + MeasuredStamp() + ", 12 min ago. The live read failed.",
                tab.LastRefreshedIndicator.Text);
            Assert.Contains("The store tables did not load.", status);
            Assert.DoesNotContain(status, m => m.StartsWith("store health: refreshed", StringComparison.Ordinal));

            /* The refresh the timer runs next reads live again: the last measured rows are not read again, and the live rows replace them. */
            reads.FailTables = false;
            await tab.RefreshAsync();
            Assert.Single(tab.TablesDataGrid.Items);
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void AReopenWithAHeldRead_SkipsTheLastMeasuredSizes_AndSoDoesARefreshOfLoadedRows()
    {
        RunTab(async (tab, reads) =>
        {
            var lastCalls = 0;
            tab.LastSizesRead = () => { lastCalls++; return Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads)); };
            tab.FreshFor = TimeSpan.Zero;
            var held = true;
            tab.HoldsTablesRead = () => held;

            await tab.RefreshAsync();
            Assert.Equal(0, lastCalls);
            Assert.Equal(1, reads.Tables);

            /* Nothing held, but rows are on screen from the first load: the timer's refresh does not go back to the last measured sizes. */
            held = false;
            await tab.RefreshAsync();
            Assert.Equal(0, lastCalls);
            Assert.Equal(2, reads.Tables);
        });
    }

    [Fact]
    public void TheFirstOpensSlowLoadLine_NamesTheStoresLastMeasurementAndItsAge()
    {
        RunTab(async (tab, reads) =>
        {
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            tab.SlowLoadThresholdMs = 0;
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads));

            await tab.RefreshAsync();

            /* The first open's line, then the live pass's own. */
            Assert.Equal(2, lines.Count);
            var line = lines[0];
            Assert.Contains("store last sizes read", line, StringComparison.Ordinal);
            Assert.Contains("sized 2 relations, from the store's last measurement taken ", line, StringComparison.Ordinal);
        });
    }

    /* #10112: a measurement younger than two hours is the open's answer: no live tables or indexes read runs. */

    [Fact]
    public void AFirstOpen_WithAMeasurementUnderTwoHours_ReadsNothingLive_AndTheRowsAndStripComeFromTheMeasurement()
    {
        RunTab(async (tab, reads) =>
        {
            var status = new List<string>();
            tab.StatusChanged += status.Add;
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(90);

            await tab.RefreshAsync();

            Assert.Equal((0, 0, 1), (reads.Tables, reads.Indexes, reads.Readiness));
            Assert.Equal(2, tab.TablesDataGrid.Items.Count);
            Assert.Equal(["ix_saved_a", "ix_saved_b"], IndexNames(tab));
            Assert.Equal(
                "Sizes are from the store's last measurement, taken " + MeasuredStamp() + ", 1 h 30 min ago. The Refresh button reads them live.",
                tab.LastRefreshedIndicator.Text);
            Assert.Contains(status, m => m.StartsWith("store health: refreshed", StringComparison.Ordinal));
        });
    }

    [Fact]
    public void AFirstOpen_WithAMeasurementOfTwoHoursOrMore_OrOneWithNoIndexHalf_StillReadsLive()
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(120);
            await tab.RefreshAsync();
            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
        });

        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(10);
            await tab.RefreshAsync();
            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
        });
    }

    [Fact]
    public void TheRefreshButton_AfterAnOpenThatReadNothingLive_ReadsLive()
    {
        RunTab(async (tab, reads) =>
        {
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads));
            tab.UtcNow = () => SizesMeasured.AddMinutes(10);
            await tab.RefreshAsync();
            Assert.Equal((0, 0), (reads.Tables, reads.Indexes));

            await tab.RefreshAsync(force: true);

            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
            Assert.Equal(["ix_things"], IndexNames(tab));
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    /// <summary>#10112: the saved index rows carry the reader's "read after the first open" note. On an open that reads nothing live that is
    /// not true, so the cell says how to get the estimate. The live read's own note stays as it is.</summary>
    [Fact]
    public void AFirstOpen_OnAFreshMeasurement_SaysPressRefreshToEstimate_AndALiveReadKeepsItsOwnNote()
    {
        RunTab(async (tab, reads) =>
        {
            var pending = IndexRow("ix_things") with { EstimateSkippedReason = EstimatePendingReason };
            tab.LastSizesRead = () => Task.FromResult<StoreLastSizesHealth?>(
                LastSizes(reads) with { Indexes = new StoreIndexHealth([pending], [], ReadAtUtc: reads.ReadAt) });
            tab.UtcNow = () => SizesMeasured.AddMinutes(90);

            await tab.RefreshAsync();

            Assert.Equal((0, 0), (reads.Tables, reads.Indexes));
            Assert.Equal("Press Refresh to estimate", Assert.IsType<StoreIndexRow>(Assert.Single(tab.IndexesDataGrid.Items)).Reclaimable);

            await tab.RefreshAsync(force: true);

            Assert.Equal((1, 1), (reads.Tables, reads.Indexes));
            Assert.Equal("below_size_floor", Assert.IsType<StoreIndexRow>(Assert.Single(tab.IndexesDataGrid.Items)).Reclaimable);
        });
    }

    [Fact]
    public void ATimerRefresh_AfterAnOpenThatReadNothingLive_FollowsTheSameRule_UntilTheMeasurementIsTwoHoursOld()
    {
        RunTab(async (tab, reads) =>
        {
            var now = SizesMeasured.AddMinutes(10);
            var lastCalls = 0;
            tab.LastSizesRead = () => { lastCalls++; return Task.FromResult<StoreLastSizesHealth?>(LastSizesWithIndexes(reads)); };
            tab.UtcNow = () => now;
            tab.FreshFor = TimeSpan.Zero;
            await tab.RefreshAsync();

            /* Still young: the timer's refresh runs the maintenance check and sizes nothing. */
            now = SizesMeasured.AddMinutes(100);
            await tab.RefreshAsync();
            Assert.Equal((0, 0, 1, 2), (reads.Tables, reads.Indexes, lastCalls, reads.Readiness));

            /* Two hours old: the newest measurement is read first, and being old, the live reads follow. */
            now = SizesMeasured.AddMinutes(130);
            await tab.RefreshAsync();
            Assert.Equal((1, 1, 2), (reads.Tables, reads.Indexes, lastCalls));
            Assert.StartsWith("Last refreshed ", tab.LastRefreshedIndicator.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void TheLastSizesNote_SaysHowOldTheMeasurementIs()
    {
        var now = new DateTime(2026, 11, 15, 12, 0, 0, DateTimeKind.Utc);
        Assert.Contains("1 relation,", StoreHealthRows.LastSizesNote(1, now.AddSeconds(-45), now));
        Assert.Contains(" 45 s ago", StoreHealthRows.LastSizesNote(1, now.AddSeconds(-45), now));
        Assert.Contains("3 relations", StoreHealthRows.LastSizesNote(3, now.AddSeconds(-125), now));
        Assert.Contains(" 2 min 5 s ago", StoreHealthRows.LastSizesNote(3, now.AddSeconds(-125), now));
        Assert.Contains("26 h 30 min ago", StoreHealthRows.LastSizesNote(3, now.AddMinutes(-1590), now));
    }
}
