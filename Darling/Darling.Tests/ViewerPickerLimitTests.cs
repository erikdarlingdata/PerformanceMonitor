using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#13801: each picker refuses the tick past its limit and shows its count line whole, and Top Waits ranks by wait time. Windows only.</summary>
[Collection(ApplicationThemeGuard.CollectionName)]
public sealed class ViewerPickerLimitTests
{
    [Fact]
    public void Pickers_DrawEveryTickedItem_AndRefuseTheOnePastTheLimit() => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        };
        app.Resources.MergedDictionaries.Add(theme);

        /* Largest wait first, with names that sort the other way round. */
        var ranked = Enumerable.Range(0, 40).Select(i => $"W_{39 - i:D2}").ToList();
        var asked = new List<string>();
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5"),
            new DarlingServer(1, "picker-limit", "picker-limit", true, null));
        tab.WaitStatsReadsOverride = new ViewerServerTab.WaitStatsTabReads(
            (_, _) => System.Threading.Tasks.Task.FromResult(ranked.ToList()),
            (types, _, _) =>
            {
                asked = types.ToList();
                return System.Threading.Tasks.Task.FromResult(new Dictionary<string, List<WaitStatsTrendPoint>>());
            });
        var window = new Window { Content = tab, Width = 1600, Height = 900 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            Invoke(tab, "PopulateWaitTypePicker", ranked.ToList());
            var items = ((IEnumerable<SelectableItem>)tab.WaitTypesList.ItemsSource).ToList();
            foreach (var item in items) item.IsSelected = false;
            foreach (var item in items.Take(25)) item.IsSelected = true;
            await (System.Threading.Tasks.Task)Invoke(tab, "UpdateWaitStatsChartFromPickerAsync", new object?[] { null })!;
            Assert.Equal(25, asked.Count);

            foreach (var item in items.Take(30)) item.IsSelected = true;
            AssertRefused(tab, "WaitType_CheckChanged", items[30]);
            AssertCountIsWhole(tab, "WaitTypeCountText", 220);

            Invoke(tab, "WaitTypeSelectAll_Click", tab, new RoutedEventArgs());
            Assert.Equal(ranked.Take(10).OrderBy(w => w, StringComparer.Ordinal), asked.OrderBy(w => w, StringComparer.Ordinal));

            /* Memory clerks: the limit, then one above. */
            var clerkNames = Enumerable.Range(0, 25).Select(i => $"CLERK_{i:D2}").ToList();
            Invoke(tab, "PopulateMemoryClerkPicker", clerkNames);
            var clerks = ((IEnumerable<SelectableItem>)tab.MemoryClerksList.ItemsSource).ToList();
            foreach (var item in clerks.Take(20)) item.IsSelected = true;
            AssertRefused(tab, "MemoryClerk_CheckChanged", clerks[20]);
            Invoke(tab, "RefreshMemoryClerkListOrder");
            AssertCountIsWhole(tab, "MemoryClerkCountText", 260);

            /* Perfmon: a pack that does not fit, then the tick past the limit. */
            var counters = PerfmonPacks.Packs["Memory Pressure"].ToList();
            Invoke(tab, "PopulatePerfmonPicker", counters.ToList());
            tab.PerfmonPackCombo.SelectedItem = "Memory Pressure";
            var shown = ((IEnumerable<SelectableItem>)tab.PerfmonCountersList.ItemsSource).ToList();
            Assert.Equal(12, shown.Count(i => i.IsSelected));
            AssertRefused(tab, "PerfmonCounter_CheckChanged", shown.First(i => !i.IsSelected));
            Assert.Contains("untick", ((TextBlock)tab.FindName("PerfmonCountText")).Text, StringComparison.Ordinal);
            AssertCountIsWhole(tab, "PerfmonCountText", 220);

            /* Select All under a search counts the ticks the search hides. */
            var hidden = shown.First(i => !i.IsSelected).DisplayName;
            tab.PerfmonSearchBox.Text = hidden;
            Invoke(tab, "PerfmonSelectAll_Click", tab, new RoutedEventArgs());
            Assert.Equal(12, shown.Count(i => i.IsSelected));
        }
        finally
        {
            window.Close();
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    [Fact]
    public void Pickers_NameTheTickedItemsWithoutALine_AndDropAStaleLeftOutCount() => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        };
        app.Resources.MergedDictionaries.Add(theme);

        var at = new DateTime(2026, 1, 15, 12, 0, 0, DateTimeKind.Unspecified);
        var types = Enumerable.Range(0, 30).Select(i => $"PREEMPTIVE_OS_AUTHENTICATIONOPS_{i:D2}").ToList();
        var measured = new List<string>();
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5"),
            new DarlingServer(1, "picker-note", "picker-note", true, null));
        tab.WaitStatsReadsOverride = new ViewerServerTab.WaitStatsTabReads(
            (_, _) => System.Threading.Tasks.Task.FromResult(types.ToList()),
            (_, _, _) => System.Threading.Tasks.Task.FromResult(measured.ToDictionary(
                t => t, _ => new List<WaitStatsTrendPoint> { new(at, 1, 0, 1) })));
        /* "Seen Once/sec" has a point and no interval, "Gone/sec" has no point. */
        tab.PerfmonTrendsReadOverride = (_, _, _) => System.Threading.Tasks.Task.FromResult(new Dictionary<string, List<PerfmonTrendPoint>>
        {
            ["Steady/sec"] = new() { new(at, 100, 60, 60) },
            ["Seen Once/sec"] = new() { new(at, 100, null, null) },
        });
        var window = new Window { Content = tab, Width = 1600, Height = 900 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            /* The count line first: a pack of 14 ticks 12, then a Select All under a search leaves nothing out. */
            var pack = PerfmonPacks.Packs["Memory Pressure"].ToList();
            Invoke(tab, "PopulatePerfmonPicker", pack.ToList());
            tab.PerfmonPackCombo.SelectedItem = "Memory Pressure";
            Invoke(tab, "RefreshPerfmonListOrder");
            Invoke(tab, "PopulatePerfmonPicker", pack.ToList());
            var count = (TextBlock)tab.FindName("PerfmonCountText");
            Assert.Contains("2 more", count.Text, StringComparison.Ordinal);
            tab.PerfmonSearchBox.Text = ((IEnumerable<SelectableItem>)tab.PerfmonCountersList.ItemsSource).First().DisplayName;
            Invoke(tab, "PerfmonSelectAll_Click", tab, new RoutedEventArgs());
            Assert.DoesNotContain("more", count.Text, StringComparison.Ordinal);

            /* The same ticks on a list that holds only them. */
            tab.PerfmonSearchBox.Text = "";
            tab.PerfmonPackCombo.SelectedItem = "General Throughput";
            tab.PerfmonPackCombo.SelectedItem = "Memory Pressure";
            Assert.Contains("2 more", count.Text, StringComparison.Ordinal);
            var ticked = ((IEnumerable<SelectableItem>)tab.PerfmonCountersList.ItemsSource).Where(i => i.IsSelected).Select(i => i.DisplayName).ToList();
            Invoke(tab, "PopulatePerfmonPicker", ticked);
            Assert.DoesNotContain("more", count.Text, StringComparison.Ordinal);

            /* 30 ticked types, none measured: three are named, all are in the hover, and the note ends inside the column. */
            Invoke(tab, "PopulateWaitTypePicker", types.ToList());
            foreach (var item in (IEnumerable<SelectableItem>)tab.WaitTypesList.ItemsSource) item.IsSelected = true;
            await (System.Threading.Tasks.Task)Invoke(tab, "UpdateWaitStatsChartFromPickerAsync", new object?[] { null })!;
            var waitNote = (TextBlock)tab.FindName("WaitTypeNoteText");
            Assert.Equal(Visibility.Visible, waitNote.Visibility);
            Assert.Contains("27 more", waitNote.Text, StringComparison.Ordinal);
            Assert.Equal(30, ((string)waitNote.ToolTip).Split('\n').Length);
            AssertCountIsWhole(tab, "WaitTypeNoteText", 220);

            measured.AddRange(types);
            await (System.Threading.Tasks.Task)Invoke(tab, "UpdateWaitStatsChartFromPickerAsync", new object?[] { null })!;
            Assert.Equal(Visibility.Collapsed, waitNote.Visibility);

            Invoke(tab, "PopulatePerfmonPicker", new List<string> { "Gone/sec", "Seen Once/sec", "Steady/sec" });
            foreach (var item in (IEnumerable<SelectableItem>)tab.PerfmonCountersList.ItemsSource) item.IsSelected = true;
            await (System.Threading.Tasks.Task)Invoke(tab, "UpdatePerfmonChartFromPickerAsync")!;
            var counterNote = (TextBlock)tab.FindName("PerfmonNoteText");
            Assert.Contains("Gone/sec", counterNote.Text, StringComparison.Ordinal);
            Assert.Contains("Seen Once/sec", counterNote.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("Steady/sec", counterNote.Text, StringComparison.Ordinal);

            /* Only counters seen once: rows are stored, so the chart does not say the window has no data. */
            foreach (var item in (IEnumerable<SelectableItem>)tab.PerfmonCountersList.ItemsSource) item.IsSelected = item.DisplayName == "Seen Once/sec";
            await (System.Threading.Tasks.Task)Invoke(tab, "UpdatePerfmonChartFromPickerAsync")!;
            var said = string.Join(" ", tab.PerfmonChart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText));
            Assert.NotEmpty(said);
            Assert.DoesNotContain("data", said, StringComparison.Ordinal);

            /* A list read that fails leaves no note from the range before it, also when that range's chart read ends after it. */
            var held = new System.Threading.Tasks.TaskCompletionSource<Dictionary<string, List<PerfmonTrendPoint>>>();
            tab.PerfmonTrendsReadOverride = (_, _, _) => held.Task;
            var older = (System.Threading.Tasks.Task)Invoke(tab, "UpdatePerfmonChartFromPickerAsync")!;
            await Assert.ThrowsAnyAsync<Exception>(() => (System.Threading.Tasks.Task)Invoke(tab, "LoadPerfmonAsync", new object?[] { null })!);
            Assert.Equal(Visibility.Collapsed, counterNote.Visibility);
            held.SetResult(new Dictionary<string, List<PerfmonTrendPoint>>());
            await older;
            Assert.Equal(Visibility.Collapsed, counterNote.Visibility);
        }
        finally
        {
            window.Close();
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    /* The box as the list makes it: bound two ways, ticked by the user, then its handler. */
    private static void AssertRefused(ViewerServerTab tab, string handler, SelectableItem item)
    {
        var box = new CheckBox { DataContext = item };
        box.SetBinding(ToggleButton.IsCheckedProperty, new Binding(nameof(SelectableItem.IsSelected)) { Source = item, Mode = BindingMode.TwoWay });
        box.IsChecked = true;
        Invoke(tab, handler, box, new RoutedEventArgs());
        Assert.False(box.IsChecked);
        Assert.False(item.IsSelected);
    }

    /* Lays the picker's card out at its column width: the count line ends inside it. */
    private static void AssertCountIsWhole(ViewerServerTab tab, string name, double columnWidth)
    {
        var text = (TextBlock)tab.FindName(name);
        FrameworkElement card = text;
        while (card is not (Border or PerformanceMonitor.Ui.ChartPanel)) card = (FrameworkElement)LogicalTreeHelper.GetParent(card);
        card.Measure(new Size(columnWidth, 600));
        card.Arrange(new Rect(0, 0, columnWidth, 600));
        card.UpdateLayout();
        var width = card.ActualWidth;
        Assert.True(text.ActualWidth > 0, name);
        var end = text.TranslatePoint(new Point(text.ActualWidth, 0), card).X;
        Assert.True(end <= width - 8, $"{name} '{text.Text}' ends at {end} in {width}");
    }

    private static object? Invoke(ViewerServerTab tab, string method, params object?[] args) =>
        typeof(ViewerServerTab).GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, args);
}
