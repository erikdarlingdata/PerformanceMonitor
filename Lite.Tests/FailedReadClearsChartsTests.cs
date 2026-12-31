using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13806: a failed read on Wait Stats, CPU, Memory, File I/O or TempDB takes the earlier range's figures off the screen and says why,
/// until the next good read. The reads fail because their view is renamed.
/// </summary>
[Collection("server-time-helper")]
[InMemoryCredentials]
public sealed class FailedReadClearsChartsTests : IDisposable
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static readonly string[] Tables =
    [
        "wait_stats", "cpu_utilization_stats", "cpu_scheduler_stats", "memory_stats", "memory_clerks", "memory_grant_stats",
        "memory_pressure_events", "plan_cache_stats", "file_io_stats", "tempdb_stats",
    ];

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public FailedReadClearsChartsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "FailedReadCharts_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    [Theory]
    [InlineData("RefreshWaitStatsAsync", 1, 0, "wait_stats", "WaitStatsChart", "")]
    [InlineData("RefreshCpuAsync", 4, 0, "cpu_utilization_stats", "CpuChart", "CpuSchedulerChart")]
    [InlineData("RefreshCpuAsync", 4, 0, "cpu_scheduler_stats", "CpuSchedulerChart", "CpuChart")]
    [InlineData("RefreshMemoryAsync", 5, 0, "memory_grant_stats", "", "MemoryChart")]
    [InlineData("RefreshMemoryAsync", 5, 1, "memory_clerks", "MemoryClerksChart", "")]
    [InlineData("RefreshMemoryAsync", 5, 2, "memory_grant_stats", "MemoryGrantSizingChart,MemoryGrantActivityChart", "")]
    [InlineData("RefreshMemoryAsync", 5, 4, "plan_cache_stats", "PlanCacheChart", "")]
    [InlineData("RefreshFileIoAsync", 6, 0, "file_io_stats", "FileIoReadChart,FileIoWriteChart,FileIoReadThroughputChart,FileIoWriteThroughputChart", "")]
    [InlineData("RefreshTempDbAsync", 7, 0, "tempdb_stats", "TempDbChart,TempDbSizeChart", "TempDbFileIoChart")]
    [InlineData("RefreshTempDbAsync", 7, 0, "file_io_stats", "TempDbFileIoChart", "TempDbChart,TempDbSizeChart")]
    public Task AFailedRead_ClearsItsCharts_AndLeavesTheOthers_UntilTheNextGoodRead(
        string load, int tabIndex, int memorySubTab, string table, string cleared, string kept) => WithTabAsync(async tab =>
    {
        Show(tab, tabIndex, memorySubTab);
        var all = Names(cleared).Concat(Names(kept)).ToList();

        Assert.Null(await LoadAsync(tab, load));
        Assert.All(all, name => AssertDrawn(tab, name));

        Break(table);
        Assert.False(string.IsNullOrWhiteSpace(await LoadAsync(tab, load, hours: 12)));
        Assert.All(Names(cleared), name =>
        {
            var chart = (WpfPlot)tab.FindName(name);
            Assert.Empty(chart.Plot.PlottableList);
            Assert.True(ServerTab.CardOf(chart)!.IsEmpty, name);
            Assert.False(string.IsNullOrWhiteSpace(ServerTab.CardOf(chart)!.EmptyText), name);
        });
        Assert.All(Names(kept), name => AssertDrawn(tab, name));

        Mend(table);
        Assert.Null(await LoadAsync(tab, load));
        Assert.All(all, name => AssertDrawn(tab, name));
    });

    /// <summary>The memory lines and the grant line come from two reads, so the line that was read stays.</summary>
    [Fact]
    public Task AFailedMemoryTrend_LeavesTheGrantLine_AndSaysWhy() => WithTabAsync(async tab =>
    {
        Show(tab, 5, 0);
        var chart = (WpfPlot)tab.FindName("MemoryChart");
        var card = ServerTab.CardOf(chart)!;
        string[] Lines() => [.. chart.Plot.PlottableList.SelectMany(p => p.LegendItems).Select(i => i.LabelText)];

        Assert.Null(await LoadAsync(tab, "RefreshMemoryAsync"));
        var all = Lines();
        Assert.True(all.Length > 1);

        Break("memory_stats");
        Assert.NotNull(await LoadAsync(tab, "RefreshMemoryAsync", hours: 12));
        Assert.Equal(["Memory Grants"], Lines());
        Assert.False(card.IsEmpty);
        Assert.Contains("failed", card.Subtitle, StringComparison.Ordinal);

        Break("memory_grant_stats");
        Assert.NotNull(await LoadAsync(tab, "RefreshMemoryAsync", hours: 12));
        Assert.Empty(chart.Plot.PlottableList);
        Assert.True(card.IsEmpty);
        Assert.Contains("failed", card.EmptyText, StringComparison.Ordinal);

        Mend("memory_stats");
        Mend("memory_grant_stats");
        Assert.Null(await LoadAsync(tab, "RefreshMemoryAsync"));
        Assert.Equal(all, Lines());
        Assert.False(card.IsEmpty);
        Assert.Equal("", card.Subtitle);
    });

    /// <summary>The figures, the grids and the note beside the charts.</summary>
    [Theory]
    [InlineData(0, "memory_stats")]
    [InlineData(1, "memory_clerks")]
    [InlineData(3, "memory_pressure_events")]
    [InlineData(4, "plan_cache_stats")]
    [InlineData(5, "memory_grant_stats")]
    public Task AFailedMemoryRead_ClearsTheFigures_AndSaysWhy(int subTab, string table) => WithTabAsync(async tab =>
    {
        Show(tab, 5, subTab);
        if (subTab == 0)
        {
            /* The figures come from the hot table while it has a row, so the rows go behind the view, as archival leaves them. */
            Execute("CREATE TABLE archived_memory_stats AS SELECT * FROM memory_stats");
            Execute("DELETE FROM memory_stats");
            Execute("CREATE OR REPLACE VIEW v_memory_stats AS SELECT * FROM archived_memory_stats");
        }

        var figure = subTab switch { 0 => "PhysicalMemoryText", 1 => "MemoryClerksTotalText", 4 => "PlanCacheTotalPlansText", 5 => "ResourceSemaphoreCollectedText", _ => null };
        var note = subTab switch { 0 => "MemoryCollectedText", 3 => "MemoryPressureEventsNoDataMessage", 4 => "PlanCacheRecommendationText", _ => null };
        string TextOf(string name) => ((TextBlock)tab.FindName(name)).Text;
        var grid = (DataGrid)tab.FindName("ResourceSemaphoreGrid");
        var pressure = (WpfPlot)tab.FindName("MemoryPressureEventsChart");

        void AssertGood()
        {
            if (figure is not null) Assert.NotEqual("--", TextOf(figure));
            if (subTab == 3) Assert.Equal(Visibility.Visible, pressure.Visibility);
            if (subTab == 3) Assert.NotEqual(Visibility.Visible, ((TextBlock)tab.FindName(note!)).Visibility);
            if (subTab == 5) Assert.NotEmpty(grid.Items);
        }

        var ownText = note is null ? null : TextOf(note);
        Assert.Null(await LoadAsync(tab, "RefreshMemoryAsync"));
        AssertGood();
        var goodText = note is null ? null : TextOf(note);

        Break(table);
        var failure = await LoadAsync(tab, "RefreshMemoryAsync");
        Assert.NotNull(failure);
        if (figure is not null) Assert.Equal("--", TextOf(figure));
        if (note is not null) Assert.DoesNotContain(TextOf(note), new[] { ownText, goodText, "", "--" });
        if (subTab == 3)
        {
            Assert.Empty(pressure.Plot.PlottableList);
            Assert.Equal(Visibility.Visible, ((TextBlock)tab.FindName(note!)).Visibility);
        }

        if (subTab == 5)
        {
            Assert.Empty(grid.Items);
            Assert.Contains(EmptyState.GetText(grid)!, failure);
        }

        Mend(table);
        Assert.Null(await LoadAsync(tab, "RefreshMemoryAsync"));
        AssertGood();
        if (note is not null) Assert.Equal(goodText, TextOf(note));
    });

    /// <summary>#14206: the pressure card says one sentence at a time: the reason when there is one, else what its samples say.</summary>
    [Fact]
    public Task TheMemoryPressureCard_ShowsOneSentence_InEachState() => WithTabAsync(async tab =>
    {
        Show(tab, 5, 3);
        var chart = (WpfPlot)tab.FindName("MemoryPressureEventsChart");
        var serverId = (int)typeof(ServerTab).GetField("_serverId", Private)!.GetValue(tab)!;
        string[] plain = [MemoryPressureBars.EmptyText(0), MemoryPressureBars.EmptyText(1)];
        async Task<List<string>> SaidAsync()
        {
            await LoadAsync(tab, "RefreshMemoryAsync");
            return SentencesOf(chart);
        }

        Assert.Empty(await SaidAsync());

        Execute("UPDATE memory_pressure_events SET memory_indicators_process = 1, memory_indicators_system = 1");
        Assert.DoesNotContain(Assert.Single(await SaidAsync()), plain); // no run is logged, so nothing watched the range

        Execute($"""
            INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT 900000 + m, {serverId}, 'FailedReadServer', 'memory_pressure_events', TIMESTAMP '{DateTime.UtcNow:yyyy-MM-dd HH:mm:ss}' - to_minutes(m), 10, 'SUCCESS', 0
            FROM (SELECT CAST(range AS INTEGER) AS m FROM range(0, 1600))
            """);
        Assert.Equal([plain[1]], await SaidAsync());

        Execute("DELETE FROM memory_pressure_events");
        Assert.Equal([plain[0]], await SaidAsync());

        Break("memory_pressure_events");
        Assert.Contains("failed", Assert.Single(await SaidAsync()), StringComparison.Ordinal);
        Mend("memory_pressure_events");
        Assert.Equal([plain[0]], await SaidAsync());

        var edition = typeof(ServerTab).GetField("_engineEdition", Private)!;
        var known = edition.GetValue(tab);
        edition.SetValue(tab, PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
        Assert.DoesNotContain(Assert.Single(await SaidAsync()), plain);
        edition.SetValue(tab, known);
        Assert.Equal([plain[0]], await SaidAsync());
    });

    /// <summary>The sentences on screen in the card's cell: the chart's own text, the card's, and the page's message. Hidden parents hide theirs.</summary>
    private static List<string> SentencesOf(WpfPlot chart)
    {
        var found = new List<string>();
        Walk((Grid)((ChartPanel)chart.Parent).Parent);
        return found;

        void Walk(DependencyObject at)
        {
            if (at is UIElement { Visibility: not Visibility.Visible })
            {
                return;
            }

            if (at is TextBlock text && !string.IsNullOrWhiteSpace(text.Text)
                && (text.Name == "PART_Empty" || text.Name.StartsWith(EmptyState.ElementName, StringComparison.Ordinal) || text.Name.EndsWith("Message", StringComparison.Ordinal)))
            {
                found.Add(text.Text);
            }

            for (var i = 0; i < VisualTreeHelper.GetChildrenCount(at); i++)
            {
                Walk(VisualTreeHelper.GetChild(at, i));
            }
        }
    }

    /// <summary>A tick in a picker reads by itself, so it puts its failure on the status line and takes it off again.</summary>
    [Theory]
    [InlineData("RefreshWaitStatsAsync", 1, "wait_stats", "UpdateWaitStatsChartFromPickerAsync", "WaitStatsChart")]
    [InlineData("RefreshMemoryAsync", 5, "memory_clerks", "UpdateMemoryClerksChartFromPickerAsync", "MemoryClerksChart")]
    public Task AFailedPick_SaysWhy_AndTheLineComesBackWithTheNextGoodPick(string load, int tabIndex, string table, string pick, string chart) => WithTabAsync(async tab =>
    {
        Show(tab, tabIndex, 1);
        Assert.Null(await LoadAsync(tab, load));
        var status = (TextBlock)tab.FindName("ConnectionStatusText");
        status.Text = "Last refresh: 10:00:00";

        Break(table);
        await (Task)Call(tab, pick)!;
        Assert.NotEqual("Last refresh: 10:00:00", status.Text);
        Assert.True(ServerTab.CardOf((WpfPlot)tab.FindName(chart))!.IsEmpty);

        Mend(table);
        await (Task)Call(tab, pick)!;
        Assert.Equal("Last refresh: 10:00:00", status.Text);
        AssertDrawn(tab, chart);
    });

    /// <summary>The chart read of the earlier range is still running when the list of the new range fails, and ends after it.</summary>
    [Theory]
    [InlineData("RefreshWaitStatsAsync", 1, "wait_stats", "UpdateWaitStatsChartFromPickerAsync", "WaitStatsChart")]
    [InlineData("RefreshMemoryAsync", 5, "memory_clerks", "UpdateMemoryClerksChartFromPickerAsync", "MemoryClerksChart")]
    public Task AnOlderChartRead_DoesNotDrawOverAFailedList(string load, int tabIndex, string table, string pick, string chart) => WithTabAsync(async tab =>
    {
        Show(tab, tabIndex, 1);
        Assert.Null(await LoadAsync(tab, load));

        var late = new HeldContext();
        var own = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(late);
        Task older;
        try { older = (Task)Call(tab, pick)!; }
        finally { SynchronizationContext.SetSynchronizationContext(own); }
        for (var turn = 0; late.Count == 0 && turn < 1000; turn++) await Task.Delay(10, TestContext.Current.CancellationToken);
        Assert.NotEqual(0, late.Count); // the older read has its rows

        Break(table);
        var failure = await LoadAsync(tab, load, hours: 12);
        for (var turn = 0; !older.IsCompleted && turn < 1000; turn++)
        {
            late.RunHeld();
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.True(older.IsCompletedSuccessfully);
        Assert.NotNull(failure);
        Assert.Empty(((WpfPlot)tab.FindName(chart)).Plot.PlottableList);
        Assert.True(ServerTab.CardOf((WpfPlot)tab.FindName(chart))!.IsEmpty);
    });

    /// <summary>Keeps what an await would run next until the test runs it.</summary>
    private sealed class HeldContext : SynchronizationContext
    {
        private readonly ConcurrentQueue<(SendOrPostCallback Run, object? State)> _held = new();

        public int Count => _held.Count;

        public override void Post(SendOrPostCallback d, object? state) => _held.Enqueue((d, state));

        public void RunHeld()
        {
            while (_held.TryDequeue(out var next)) next.Run(next.State);
        }
    }

    private static string[] Names(string list) => list.Split(',', StringSplitOptions.RemoveEmptyEntries);

    private static void AssertDrawn(ServerTab tab, string name)
    {
        var chart = (WpfPlot)tab.FindName(name);
        Assert.True(chart.Plot.PlottableList.Any(p => p.LegendItems.Any()), name + " has no series");
        Assert.False(ServerTab.CardOf(chart)!.IsEmpty, name);
    }

    private static void Show(ServerTab tab, int tabIndex, int memorySubTab)
    {
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = tabIndex;
        if (tabIndex == 5) ((TabControl)tab.FindName("MemorySubTabControl")).SelectedIndex = memorySubTab;
    }

    private static object? Call(ServerTab tab, string method, params object?[] args) => typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args);

    /// <summary>The type lists are cached by the length of their window, so a list read that has to fail takes another length.</summary>
    private static async Task<string?> LoadAsync(ServerTab tab, string method, int hours = 24)
    {
        var now = DateTime.UtcNow;
        var load = (Task)Call(tab, method, hours, now.AddHours(-hours), now)!;
        await load;
        return load is Task<string?> named ? await named : null;
    }

    private void Break(string table) => Execute($"ALTER VIEW v_{table} RENAME TO gone_{table}");

    private void Mend(string table) => Execute($"ALTER VIEW gone_{table} RENAME TO v_{table}");

    private void Execute(string sql)
    {
        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }

    /// <summary>Two collections of every table the tabs read, each column filled by its type.</summary>
    private void Seed(int serverId)
    {
        var id = 0;
        foreach (var table in Tables)
        {
            var columns = new List<(string Name, string Type)>();
            using (_duckDb.AcquireReadLock())
            using (var connection = _duckDb.CreateConnection())
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText = $"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{table}' ORDER BY ordinal_position";
                using var reader = command.ExecuteReader();
                while (reader.Read()) columns.Add((reader.GetString(0), reader.GetString(1)));
            }

            foreach (var minutesAgo in new[] { 20, 10 })
            {
                foreach (var database in new[] { "Sales", "tempdb" })
                {
                    var at = $"TIMESTAMP '{DateTime.UtcNow.AddMinutes(-minutesAgo):yyyy-MM-dd HH:mm:ss}'";
                    id--;
                    var values = columns.Select(c => c.Name switch
                    {
                        "collection_id" => $"{id}",
                        "server_id" => $"{serverId}",
                        "database_name" => $"'{database}'",
                        "wait_type" => "'SOS_SCHEDULER_YIELD'",
                        "clerk_type" => "'MEMORYCLERK_SQLGENERAL'",
                        "sample_interval_seconds" => "600",
                        _ when c.Type.StartsWith("TIMESTAMP", StringComparison.Ordinal) => at,
                        _ when c.Type == "VARCHAR" => $"'{database}'",
                        _ when c.Type == "BOOLEAN" => "false",
                        _ => "5",
                    });
                    Execute($"INSERT INTO {table} ({string.Join(", ", columns.Select(c => c.Name))}) VALUES ({string.Join(", ", values)})");
                }
            }
        }
    }

    /// <summary>A real ServerTab over the seeded store, with no live connection and no refresh of its own.</summary>
    private async Task WithTabAsync(Func<ServerTab, Task> body)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "FailedReadServer", DisplayName = "FailedReadServer", IsEnabled = true, CreatedDate = new DateTime(2026, 11, 1) };
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            var clockBefore = ServerTimeHelper.ActiveServerClock;   // the tab sets it
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
                Seed((int)typeof(ServerTab).GetField("_serverId", Private)!.GetValue(tab)!);
                await body(tab);
            }
            finally
            {
                tab.StopRefresh();
                ServerTimeHelper.ActiveServerClock = clockBefore;
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });
    }
}
