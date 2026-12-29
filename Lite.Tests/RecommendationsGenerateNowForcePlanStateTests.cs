/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis.Recommendations;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8542: the Recommendations tab's Generate now button renders the analysis it just ran, and its cards
/// follow the store's forcing state the way the stored load's cards do. The real tab is shown on the
/// shared STA thread over a store that holds two regressed queries and an automatic-plan-correction row
/// withdrawing the engine's recommendation for one best plan; the button is clicked and the realized
/// cards are read.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class RecommendationsGenerateNowForcePlanStateTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string Db = "AppDb";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = -8_542_000;
    private DuckDBConnection? _seedConn;

    public RecommendationsGenerateNowForcePlanStateTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _tempDir = Path.Combine(Path.GetTempPath(), "GenerateNowForcePlan_" + Guid.NewGuid().ToString("N")[..8]);
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);
        /* Windows auth so AddServer never touches the credential store. */
        _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" };
        _serverManager.AddServer(server);
        /* The id the tab resolves the selected server to, so the rows below are the rows it reads. */
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task GenerateNow_GivesNoForceStatement_ForATargetTheStoreBlocks()
    {
        var now = DateTime.UtcNow;
        var windowEnd = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc).AddMinutes(-1);

        /* More than a day of wait history, so the analysis runs, and waits too light to raise a finding of their own. */
        await PlantWaitAsync(windowEnd.AddHours(-30), 0L);
        for (var i = 0; i <= 16; i++)
            await PlantWaitAsync(windowEnd.AddHours(-4).AddMinutes(15 * i), i == 0 ? 0L : 10L);

        /* Two queries whose plan regressed inside the window: 201 from plan 11 (74 ms to 1.2 s over 30 runs) and
           202 from plan 12 (21 us to 455 us over 30,000 runs). Each best plan last ran five days ago. */
        var earlier = now.AddDays(-5);
        await PlantQueryStorePlanAsync(201, 11, "A201", execs: 30, cpuUs: 74_000, lastExec: earlier);
        await PlantQueryStorePlanAsync(201, 19, "B201", execs: 30, cpuUs: 1_200_000, lastExec: now.AddMinutes(-30));
        await PlantQueryStorePlanAsync(202, 12, "A202", execs: 30_000, cpuUs: 21, lastExec: earlier);
        await PlantQueryStorePlanAsync(202, 29, "B202", execs: 30_000, cpuUs: 455, lastExec: now.AddMinutes(-20));

        /* The engine recommended plan 12 for query 202 and withdrew it: apc_withdrew_it. */
        await PlantWithdrawnRecommendationAsync(now.AddMinutes(-20), queryId: 202, lastGoodPlanId: 12);

        var (commands, shown) = StaTestThread.Run(() => WithTheme(() =>
        {
            var found = new List<string>();
            var state = string.Empty;
            var tab = new RecommendationsTab { IsShown = () => true };
            var window = new Window { Content = tab, Width = 1000, Height = 700, Left = 0, Top = 0, WindowStyle = WindowStyle.None, ResizeMode = ResizeMode.NoResize };
            StaTestThread.ShowOffScreen(window);
            try
            {
                /* Under the dispatcher's own context, as on the app's UI thread, so the tab's handlers resume on this thread after they await. */
                StaTestThread.WithDispatcherContext(() =>
                {
                    tab.Initialize(_duckDb, _serverManager, scheduleManager: null, openTabClock: _ => null);
                    PumpUntilLoaded(tab, "the tab's first load");
                    StaTestThread.WaitForIdle(tab.Dispatcher, StaTestThread.IdleLimit);

                    tab.GenerateNowButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                    Assert.Equal("Generating…", tab.StatusText.Text);
                    PumpUntilLoaded(tab, "Generate now");
                    StaTestThread.WaitForIdle(tab.Dispatcher, StaTestThread.IdleLimit);
                    Assert.Equal(string.Empty, tab.StatusText.Text);

                    /* The cards the list realized, and what the tab showed, for a failure to say. */
                    var cards = ClippedTextProbe.Descendants(tab)
                        .OfType<FrameworkElement>()
                        .Select(element => element.DataContext)
                        .OfType<LiteRecommendationCardViewModel>()
                        .Distinct()
                        .ToList();
                    found.AddRange(cards.Select(card => card.CopyPasteSql ?? string.Empty));
                    state = $"{cards.Count} cards [{string.Join("; ", cards.Select(card => card.Title))}]"
                        + $", list {tab.SectionsScroll.Visibility}, all-clear {tab.EmptyMessage.Visibility}"
                        + $", insufficient data {tab.InsufficientDataMessage.Visibility} \"{tab.InsufficientDataMessage.Text}\""
                        + $", window empty {tab.WindowEmptyMessage.Visibility} \"{tab.WindowEmptyMessage.Text}\"";
                });

                return (found, state);
            }
            finally
            {
                window.Close();
            }
        }));

        /* Every line SQL Server would run, across the cards Generate now rendered. */
        var runnable = commands
            .SelectMany(command => command.Split('\n'))
            .Select(line => line.Trim())
            .Where(line => line.Length > 0 && !line.StartsWith("--", StringComparison.Ordinal))
            .ToList();

        Assert.True(Forces(runnable, 201, 11), $"the target the store holds nothing against keeps its statement on the Generate now card; the tab showed {shown}");
        Assert.False(Forces(runnable, 202, 12), "plan 12 is apc_withdrew_it in the store, and the Generate now card must not give a runnable force statement for it");
    }

    /// <summary>
    /// #11994: a load that fails has no answer, so the tab ends the spinner on its failed notice and never shows the all-clear. The
    /// store here is a file nothing created the tables in, so the findings read throws.
    /// </summary>
    [Fact]
    public void AFailedLoad_ShowsTheFailedNotice_NotTheAllClear()
    {
        using var emptyStore = new DuckDbInitializer(Path.Combine(_tempDir, "no-tables.duckdb"));

        var (failed, allClear) = StaTestThread.Run(() => WithTheme(() =>
        {
            var tab = new RecommendationsTab { IsShown = () => true };
            StaTestThread.WithDispatcherContext(() =>
            {
                tab.Initialize(emptyStore, _serverManager, scheduleManager: null, openTabClock: _ => null);
                PumpUntilLoaded(tab, "the tab's load");
            });
            return (((UIElement)tab.FindName("FailedMessage"))?.Visibility, tab.EmptyMessage.Visibility);
        }));

        Assert.Equal(Visibility.Collapsed, allClear);
        Assert.Equal(Visibility.Visible, failed);
    }

    /// <summary>#13606: another server is picked while the first one's read runs, and that read fails. The picked server is still read.</summary>
    [Fact]
    public void AServerPickedDuringAReadThatFails_IsStillRead()
    {
        _serverManager.AddServer(new ServerConnection { ServerName = "SecondServer", DisplayName = "SecondServer" });
        var read = new List<int>();
        var failed = StaTestThread.Run(() => WithTheme(() =>
        {
            var tab = new RecommendationsTab { IsShown = () => true };
            var first = new TaskCompletionSource<List<LiteRecommendationItem>>();
            tab.ReadOverride = id =>
            {
                read.Add(id);
                return read.Count == 1 ? first.Task : Task.FromResult(new List<LiteRecommendationItem>());
            };
            StaTestThread.WithDispatcherContext(() =>
            {
                tab.Initialize(_duckDb, _serverManager, scheduleManager: null, openTabClock: _ => null);
                tab.ServerSelector.SelectedIndex = 1;
                _ = tab.RefreshDataAsync();
                first.SetException(new InvalidOperationException("the first server's read"));
                PumpUntilLoaded(tab, "the picked server's load");
            });
            return ((UIElement)tab.FindName("FailedMessage")).Visibility;
        }));

        Assert.Equal(2, read.Distinct().Count());
        Assert.Equal(Visibility.Collapsed, failed);
    }

    /// <summary>#13879: a pass that could not read most facts leaves the stored cards. The tab says so above them, until a later pass stores its findings.</summary>
    [Fact]
    public void StoredCards_CarryTheNoteOfAPassThatCouldNotReadMostFacts_UntilALaterPass()
    {
        const string Note = "most facts could not be read";
        var passes = PerformanceMonitorLite.Analysis.QuietPasses.For(_duckDb);
        var shown = StaTestThread.Run(() => WithTheme(() =>
        {
            var tab = new RecommendationsTab
            {
                IsShown = () => true,
                ReadOverride = _ => Task.FromResult(new List<LiteRecommendationItem>
                {
                    new() { IncidentId = "i1", Severity = LiteRecommendationSeverity.Warning, RawSeverity = 2, Title = "Plan cache bloat", AdviceText = "Advice.", ServerName = "TestServer" },
                }),
            };
            var texts = new List<(Visibility, string)>();
            StaTestThread.WithDispatcherContext(() =>
            {
                passes.RecordUnread(_serverId, Note);
                tab.Initialize(_duckDb, _serverManager, scheduleManager: null, openTabClock: _ => null);
                PumpUntilLoaded(tab, "the load after the pass that could not read");
                texts.Add((tab.ReplicaNoteText.Visibility, tab.ReplicaNoteText.Text));
                passes.ReadAgain(_serverId);
                _ = tab.RefreshDataAsync();
                PumpUntilLoaded(tab, "the load after a full pass");
                texts.Add((tab.ReplicaNoteText.Visibility, tab.ReplicaNoteText.Text));
            });
            return texts;
        }));

        Assert.Equal((Visibility.Visible, Note), shown[0]);
        Assert.Equal(Visibility.Collapsed, shown[1].Item1);
    }

    /// <summary>#13998: a fault while the answer is drawn ends the spinner on the failed notice. The seam throws when the note is written.</summary>
    [Fact]
    public void AFaultWhileDrawing_ShowsTheFailedNotice()
    {
        var passes = PerformanceMonitorLite.Analysis.QuietPasses.For(_duckDb);
        var (ended, loading, failed) = StaTestThread.Run(() => WithTheme(() =>
        {
            var tab = new RecommendationsTab
            {
                IsShown = () => true,
                ReadOverride = _ => Task.FromResult(new List<LiteRecommendationItem>
                {
                    new() { IncidentId = "i1", Severity = LiteRecommendationSeverity.Warning, RawSeverity = 2, Title = "Plan cache bloat", AdviceText = "Advice.", ServerName = "TestServer" },
                }),
            };
            Task load = Task.CompletedTask;
            StaTestThread.WithDispatcherContext(() =>
            {
                tab.Initialize(_duckDb, _serverManager, scheduleManager: null, openTabClock: _ => null);
                PumpUntilLoaded(tab, "the first load");
                passes.RecordUnread(_serverId, "most facts could not be read");
                var text = DependencyPropertyDescriptor.FromProperty(TextBlock.TextProperty, typeof(TextBlock));
                EventHandler fault = (_, _) =>
                {
                    if (tab.ReplicaNoteText.Text.Length > 0) throw new InvalidOperationException("the note could not be drawn");
                };
                text.AddValueChanged(tab.ReplicaNoteText, fault);
                try
                {
                    load = tab.RefreshDataAsync();
                    TestWait.WaitUntil(
                        () =>
                        {
                            StaTestThread.WaitForIdle(tab.Dispatcher, StaTestThread.IdleLimit);
                            return load.IsCompleted;
                        },
                        TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(5), "the load did not end");
                }
                finally
                {
                    text.RemoveValueChanged(tab.ReplicaNoteText, fault);
                }
            });
            return (load.IsCompletedSuccessfully, tab.LoadingOverlay.IsLoading, ((UIElement)tab.FindName("FailedMessage")).Visibility);
        }));

        Assert.Equal((true, false, Visibility.Visible), (ended, loading, failed));
    }

    /// <summary>#13891: leaving the page drops the answer that arrives afterwards and ends the spinner. The next show reads once, and a show
    /// after a finished read reads nothing.</summary>
    [Fact]
    public void LeavingThePage_DropsTheReadThatRuns_AndTheNextShowReadsOnce()
    {
        var found = StaTestThread.Run(() => WithTheme(() =>
        {
            var reads = new List<TaskCompletionSource<List<LiteRecommendationItem>>>();
            var tab = new RecommendationsTab
            {
                ReadOverride = _ =>
                {
                    var read = new TaskCompletionSource<List<LiteRecommendationItem>>(TaskCreationOptions.RunContinuationsAsynchronously);
                    lock (reads) reads.Add(read);
                    return read.Task;
                },
            };
            var window = new Window { Content = tab, Width = 1000, Height = 700, WindowStyle = WindowStyle.None, ResizeMode = ResizeMode.NoResize };
            StaTestThread.ShowOffScreen(window);
            var steps = new List<string>();
            try
            {
                StaTestThread.WithDispatcherContext(() =>
                {
                    void Settle() => StaTestThread.WaitForIdle(tab.Dispatcher, StaTestThread.IdleLimit);
                    void Note(string step) => steps.Add($"{step}: {reads.Count} reads, loading {tab.LoadingOverlay.IsLoading}, cards {tab.SectionsList.ItemsSource is not null}");
                    void WaitFor(Func<bool> done, string what) => TestWait.WaitUntil(
                        () =>
                        {
                            Settle();
                            return done();
                        },
                        TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(5), what);

                    void WaitForRead(int count) => WaitFor(() => { lock (reads) return reads.Count == count; }, $"read {count} did not start");
                    var busy = typeof(RecommendationsTab).GetField("_isBusy", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

                    tab.Initialize(_duckDb, _serverManager, scheduleManager: null, openTabClock: _ => null);
                    WaitForRead(1);
                    tab.Visibility = Visibility.Collapsed;
                    Settle();
                    Note("left");
                    _ = tab.RefreshDataAsync();
                    reads[0].SetResult([Card("stopped")]);
                    WaitFor(() => !(bool)busy.GetValue(tab)!, "the stopped load did not end");
                    Note("answered while away");

                    tab.Visibility = Visibility.Visible;
                    WaitForRead(2);
                    reads[1].SetResult([Card("shown")]);
                    PumpUntilLoaded(tab, "the load after the return");
                    Note("back");

                    tab.Visibility = Visibility.Collapsed;
                    Settle();
                    tab.Visibility = Visibility.Visible;
                    Settle();
                    Note("back again");
                });
                return steps;
            }
            finally
            {
                window.Close();
            }
        }));

        Assert.Equal(
        [
            "left: 1 reads, loading False, cards False",
            "answered while away: 1 reads, loading False, cards False",
            "back: 2 reads, loading False, cards True",
            "back again: 2 reads, loading False, cards True",
        ], found);

        static LiteRecommendationItem Card(string title) =>
            new() { IncidentId = title, Severity = LiteRecommendationSeverity.Warning, RawSeverity = 2, Title = title, AdviceText = "Advice.", ServerName = "TestServer" };
    }

    private static bool Forces(IEnumerable<string> runnableLines, long queryId, long planId) =>
        runnableLines.Any(line =>
            line.Contains("sp_query_store_force_plan", StringComparison.Ordinal) &&
            line.Contains($"@query_id = {queryId},", StringComparison.Ordinal) &&
            line.Contains($"@plan_id = {planId};", StringComparison.Ordinal));

    /// <summary>
    /// Pumps the dispatcher until the tab has no load or generate in flight. A pass turns the loading overlay on before its
    /// first await and off in its last step, and a pass that follows another (a reload asked for while the tab was busy)
    /// starts inside that same step. So each frame ends on the overlay's own change, and the overlay still being off once
    /// that step has run means the tab is idle. The timer only ends a wait that would never finish.
    /// </summary>
    private static void PumpUntilLoaded(RecommendationsTab tab, string what)
    {
        var isLoading = DependencyPropertyDescriptor.FromProperty(LoadingOverlay.IsLoadingProperty, typeof(LoadingOverlay));
        while (tab.LoadingOverlay.IsLoading)
        {
            var frame = new DispatcherFrame();
            var turnedOff = false;
            EventHandler changed = (_, _) =>
            {
                if (!tab.LoadingOverlay.IsLoading)
                {
                    turnedOff = true;
                    frame.Continue = false;
                }
            };
            var expiry = new DispatcherTimer(DispatcherPriority.Send, tab.Dispatcher)
            {
                Interval = StaHost.WithinGuard(TimeSpan.FromSeconds(120), out _),
            };
            expiry.Tick += (_, _) => frame.Continue = false;
            isLoading.AddValueChanged(tab.LoadingOverlay, changed);
            try
            {
                expiry.Start();
                Dispatcher.PushFrame(frame);
            }
            finally
            {
                expiry.Stop();
                isLoading.RemoveValueChanged(tab.LoadingOverlay, changed);
            }

            Assert.True(turnedOff, $"{what} did not finish");
        }
    }

    private static T WithTheme<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var saved = app.Resources.MergedDictionaries.ToList();
        app.Resources.MergedDictionaries.Clear();
        app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") });
        app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") });
        try
        {
            return body();
        }
        finally
        {
            app.Resources.MergedDictionaries.Clear();
            foreach (var dictionary in saved)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }
        }
    }

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        return _seedConn;
    }

    private async Task PlantWaitAsync(DateTime at, long deltaWaitMs)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type,
     waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, 'TestServer', 'SOS_SCHEDULER_YIELD', $4, $5, 0, $4, $5, 0)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(at);
        P(_serverId);
        P(deltaWaitMs > 0 ? 10L : 0L);
        P(deltaWaitMs);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task PlantQueryStorePlanAsync(long queryId, long planId, string planHash, long execs, double cpuUs, DateTime lastExec)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, query_plan_hash, execution_count,
     avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
     runtime_stats_interval_id, interval_start_time_utc, is_forced_plan, force_failure_count)
VALUES ($1, $2, $3, 'TestServer', $4, $5, $6, 'Regular', $7, $7, $8, $9, $10, $11, $12, $12, 1, 1, 1, $6, $7, false, 0)";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(lastExec);
        P(_serverId);
        P(Db);
        P(queryId);
        P(planId);
        P(lastExec.AddMinutes(-10));
        P("SELECT " + queryId);
        P("0xQ" + queryId);
        P(planHash);
        P(execs);
        P(cpuUs);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task PlantWithdrawnRecommendationAsync(DateTime at, long queryId, long lastGoodPlanId)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO plan_correction
    (collection_id, collection_time, server_id, server_name, database_name,
     force_last_good_plan_desired_state, force_last_good_plan_actual_state,
     recommendation_name, recommendation_state, recommendation_state_reason, score,
     query_id, regressed_plan_id, last_good_plan_id, last_good_plan_is_forced, execute_action_initiated_by)
VALUES ($1, $2, $3, 'TestServer', $4, 'OFF', 'OFF', $5, 'Expired', 'TempTableChanged', 50, $6, 7, $7, false, 'System')";
        void P(object v) => cmd.Parameters.Add(new DuckDBParameter { Value = v });
        P(_nextId--);
        P(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        P(_serverId);
        P(Db);
        P("PR_" + queryId);
        P(queryId);
        P(lastGoodPlanId);
        await cmd.ExecuteNonQueryAsync();
    }
}
