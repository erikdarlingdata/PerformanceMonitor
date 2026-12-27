using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#13801: the Wait Stats tab draws each ticked wait, refuses the one past its limit, and Top Waits ranks by wait time. Windows only.</summary>
public sealed class ViewerPickerLimitTests
{
    [Fact]
    public void WaitStatsTab_DrawsEveryTickedWait_AndTopWaitsTakesTheLargest() => StaTestThread.Run(async () =>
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
            var extra = items[30];
            extra.IsSelected = true;
            var box = new CheckBox { DataContext = extra, IsChecked = true };
            Invoke(tab, "WaitType_CheckChanged", box, new RoutedEventArgs());
            Assert.False(box.IsChecked);

            Invoke(tab, "WaitTypeSelectAll_Click", tab, new RoutedEventArgs());
            Assert.Equal(ranked.Take(10).OrderBy(w => w, StringComparer.Ordinal), asked.OrderBy(w => w, StringComparer.Ordinal));
        }
        finally
        {
            window.Close();
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    private static object? Invoke(ViewerServerTab tab, string method, params object?[] args) =>
        typeof(ViewerServerTab).GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, args);
}
