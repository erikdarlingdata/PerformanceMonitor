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
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8310: the Viewer's FinOps pages, rendered on the real tab with the Dark theme, show what they hold. The 7-Day Provisioning Trend's
/// Status reads whole; Expensive Queries and Cost Savings keep every column header named and inside the grid at the width a maximized
/// window leaves the tab; the Cost Savings Detail tooltip stays inside a 900 px window; and the two Index Analysis grids show no
/// horizontal scroll bar while they are empty; High Impact shows one empty sentence, not two; and the 7-Day Provisioning Trend shows the
/// stolen memory that decides a low-CPU day, gives the day's reason on its Status, and says which window the badge covers. Lite's twin is
/// FinOpsPagesReadabilityTests in Lite.Tests.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerFinOpsPagesReadabilityTests
{
    private const int MaximizedTabWidth = 1270;
    private const int MinimumTabWidth = 860;

    [Theory]
    [InlineData(MinimumTabWidth, 600)]
    [InlineData(MaximizedTabWidth, 925)]
    public void TheProvisioningTrend_ShowsEveryStatusWhole(int width, int height)
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(width, height, (tab, window) =>
        {
            ((FrameworkElement)tab.FindName("FinOpsUtilizationContent")).Visibility = Visibility.Visible;
            ((FrameworkElement)tab.FindName("FinOpsSummaryContent")).Visibility = Visibility.Visible;
            ((FrameworkElement)tab.FindName("FinOpsNoUtilizationMessage")).Visibility = Visibility.Collapsed;
            ((FrameworkElement)tab.FindName("FinOpsProvisioningTrendCard")).Visibility = Visibility.Visible;
            var grid = (DataGrid)tab.FindName("FinOpsProvisioningTrendGrid");
            grid.ItemsSource = new[] { "UNDER_PROVISIONED", "OVER_PROVISIONED", "RIGHT_SIZED" }
                .Select((status, i) => new ProvisioningTrendRow { Day = new DateTime(2026, 11, 1 + i), Status = status, AvgCpuPct = 40 + i, P95CpuPct = 70 + i, MaxCpuPct = 90, MemoryRatio = 1.5m })
                .ToList();
            Reveal(grid);
            Settle(window);
            grid.BringIntoView();
            Settle(window);

            var found = new List<string>();
            var statuses = Cells(grid, "StatusDisplay").ToList();
            if (statuses.Count == 0)
            {
                found.Add($"{width}x{height}: no Status cell was realized");
            }
            found.AddRange(statuses.Where(c => !Whole(c)).Select(c => $"{width}x{height}: '{c.Text}' is cut in a {c.ActualWidth:0.#} px Status cell"));
            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /* The walk's maximized tab, and the tab a 1280 px window leaves beside the sidebar. The host is sized, not the window, so a small
       screen cannot clamp the tab. */
    [Theory]
    [InlineData(MaximizedTabWidth)]
    [InlineData(1000)]
    public void ExpensiveQueriesAndCostSavings_KeepEveryColumnHeaderNamedAndInsideTheGrid_WhenMaximized(int width)
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(width, 925, (tab, window) =>
        {
            var found = new List<string>();

            var recommendations = (DataGrid)tab.FindName("FinOpsRecommendationsDataGrid");
            recommendations.ItemsSource = Recommendations();
            Reveal(recommendations);
            Settle(window);
            found.AddRange(HeadersOutside("Cost Savings", recommendations));

            var expensive = (DataGrid)tab.FindName("FinOpsExpensiveQueriesDataGrid");
            expensive.ItemsSource = ExpensiveQueries();
            Reveal(expensive);
            Settle(window);
            expensive.BringIntoView();
            Settle(window);
            /* The Viewer's header chrome makes its eight Expensive Queries headers about 1,030 px at their natural widths, so below a 1,100 px tab the
               grid scrolls: every header is still named and whole, and the one past the edge is reachable by the scroll bar. */
            found.AddRange(HeadersOutside("Expensive Queries", expensive, reachableByScroll: width < 1100));
            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    [Fact]
    public void TheCostSavingsDetailTooltip_StaysInsideA900PxWindow()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MinimumTabWidth, 600, (tab, window) =>
        {
            var grid = (DataGrid)tab.FindName("FinOpsRecommendationsDataGrid");
            grid.ItemsSource = Recommendations();
            Reveal(grid);
            Settle(window);
            var detail = Cells(grid, "Detail").FirstOrDefault() ?? throw new Xunit.Sdk.XunitException("no Detail cell was realized");

            var tip = detail.ToolTip as ToolTip ?? new ToolTip { Content = detail.ToolTip };
            tip.DataContext = detail.DataContext;
            tip.PlacementTarget = detail;
            tip.IsOpen = true;
            try
            {
                Settle(window);
                var found = new List<string>();
                if (tip.ActualWidth > window.ActualWidth + 0.5)
                {
                    found.Add($"the Detail tooltip is {tip.ActualWidth:0} px wide in a {window.ActualWidth:0} px window");
                }
                if (tip.ActualWidth <= 0)
                {
                    found.Add("the Detail tooltip did not open");
                }
                return found;
            }
            finally
            {
                tip.IsOpen = false;
            }
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// Before a read the Index Analysis page shows one message over both grids and their titles, not a message under a bare
    /// rollup grid (#8621). A read that returns rows swaps the message for the grids, and an empty one swaps them back.
    /// </summary>
    [Fact]
    public void TheIndexAnalysisPage_ShowsOneEmptyState_UntilAReadReturnsRows()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MinimumTabWidth, 600, (tab, window) =>
        {
            var rollup = (DataGrid)tab.FindName("FinOpsIndexAnalysisRollupGrid");
            var detail = (DataGrid)tab.FindName("FinOpsIndexAnalysisDetailGrid");
            var titles = new[] { ("rollup title", (FrameworkElement)tab.FindName("FinOpsIndexAnalysisRollupTitle")), ("recommendations title", (FrameworkElement)tab.FindName("FinOpsIndexAnalysisDetailTitle")) };
            var message = (TextBlock)tab.FindName("FinOpsIndexAnalysisNoDataMessage");
            var holdRows = typeof(FinOpsTab).GetMethod("IndexAnalysisGridsHoldRows", BindingFlags.Instance | BindingFlags.NonPublic)!;
            Reveal(rollup);
            Settle(window);

            var found = new List<string>();
            void Expect(string moment, bool shown)
            {
                foreach (var (name, element) in new[] { ("rollup grid", (FrameworkElement)rollup), ("recommendations grid", detail) }.Concat(titles))
                {
                    if (element.IsVisible != shown)
                    {
                        found.Add($"{moment}: the {name} IsVisible is {element.IsVisible}, expected {shown}");
                    }
                }
            }

            Expect("before a read", shown: false);
            if (!message.IsVisible)
            {
                found.Add("before a read: the empty message is not showing");
            }
            if (Grid.GetRow(message) != 0 || Grid.GetRowSpan(message) != 4)
            {
                found.Add($"the message sits in row {Grid.GetRow(message)} spanning {Grid.GetRowSpan(message)} rows; it must cover both grids");
            }

            holdRows.Invoke(tab, [true]);
            message.Visibility = Visibility.Collapsed;
            Settle(window);
            Expect("after a read with rows", shown: true);
            foreach (var (name, grid) in new[] { ("rollup", rollup), ("recommendations", detail) })
            {
                if (grid.HorizontalScrollBarVisibility != ScrollBarVisibility.Auto)
                {
                    found.Add($"after a read with rows: the {name} grid's horizontal scroll bar is {grid.HorizontalScrollBarVisibility}, expected Auto");
                }
            }

            holdRows.Invoke(tab, [false]);
            message.Visibility = Visibility.Visible;
            Settle(window);
            Expect("after a read with no rows", shown: false);
            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// #8880: the Index Analysis roll-up grid draws a Heaps column after Unused, and each roll-up row's heap count shows in it.
    /// </summary>
    [Fact]
    public void TheIndexAnalysisRollup_DrawsAHeapsColumnAfterUnused_WithEachRowsCount()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MaximizedTabWidth, 925, (tab, window) =>
        {
            var rollup = (DataGrid)tab.FindName("FinOpsIndexAnalysisRollupGrid");
            Reveal(rollup);
            typeof(FinOpsTab).GetMethod("IndexAnalysisGridsHoldRows", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, [true]);
            ((FrameworkElement)tab.FindName("FinOpsIndexAnalysisNoDataMessage")).Visibility = Visibility.Collapsed;
            rollup.ItemsSource = ViewerDataService.ProjectRollups(new PerformanceMonitor.Common.IndexCleanupAnalysisResult
            {
                OverallRollup = new PerformanceMonitor.Common.IndexCleanupRollup { Heaps = 1234, UnusedIndexes = 5 },
                DatabaseRollups = [new PerformanceMonitor.Common.IndexCleanupRollup { DatabaseName = "Sales", DatabaseId = 7, Heaps = 1234, UnusedIndexes = 5 }],
            });
            Settle(window);

            var found = new List<string>();
            var headers = ClippedTextProbe.Descendants(rollup).OfType<DataGridColumnHeader>().Where(h => h.Column is not null)
                .OrderBy(h => h.Column.DisplayIndex).ToList();
            var heapsHeader = headers.FirstOrDefault(h => Equals(h.Column.Header, "Heaps"));
            if (heapsHeader is null || !heapsHeader.IsVisible || heapsHeader.ActualWidth <= 0)
            {
                found.Add("the roll-up grid draws no Heaps column header");
                return found;
            }

            var before = headers.LastOrDefault(h => h.Column.DisplayIndex < heapsHeader.Column.DisplayIndex);
            if (!Equals(before?.Column.Header, "Unused"))
            {
                found.Add($"the Heaps column follows '{before?.Column.Header}', not Unused");
            }

            var cells = ClippedTextProbe.Descendants(rollup).OfType<DataGridCell>().Where(c => c.Column == heapsHeader.Column)
                .Select(c => string.Join("", ClippedTextProbe.Descendants(c).OfType<TextBlock>().Where(b => b.IsVisible).Select(b => b.Text)))
                .ToList();
            if (cells.Count != 2 || cells.Any(text => text != "1,234"))
            {
                found.Add($"the Heaps cells read [{string.Join(", ", cells)}], not 1,234 on the overall row and the database row");
            }

            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    [Fact]
    public void HighImpact_ShowsOneEmptySentence_WhenTheWindowHasNoRows()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MaximizedTabWidth, 925, (tab, window) =>
        {
            var grid = (DataGrid)tab.FindName("FinOpsHighImpactDataGrid");
            Reveal(grid);
            Settle(window);
            /* The two statements the loader runs for an empty read: the filter manager takes the empty list, and the page's sentence is shown. */
            var manager = typeof(FinOpsTab).GetField("_finopsHighImpactFilterMgr", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tab)!;
            manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [new List<HighImpactQueryRow>()]);
            ((FrameworkElement)tab.FindName("FinOpsHighImpactNoDataMessage")).Visibility = Visibility.Visible;
            Settle(window);

            var host = (Panel)VisualTreeHelper.GetParent(grid);
            var sentences = Descendants(host).OfType<TextBlock>()
                .Where(t => t.IsVisible && t.ActualWidth > 0 && t.Text.StartsWith("No ", StringComparison.Ordinal) && !Descendants(grid).Contains(t))
                .ToList();
            var found = new List<string>();
            if (sentences.Count != 1)
            {
                found.Add($"High Impact shows {sentences.Count} empty sentences: {string.Join(" | ", sentences.Select(t => t.Text))}");
            }
            found.AddRange(sentences.Where(t => !IsSeen(host, t)).Select(t => $"High Impact: '{t.Text}' is laid out but not seen; something paints over it"));
            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    [Fact]
    public void VersionStore_HidesItsGrid_WhenItsOneMessageStands()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MaximizedTabWidth, 925, (tab, window) =>
        {
            var grid = (DataGrid)tab.FindName("FinOpsPvsStatsDataGrid");
            Reveal(grid);
            Settle(window);
            /* The two statements the loader runs for an empty read: the filter manager takes the empty list, and the page's sentence is shown. */
            var manager = typeof(FinOpsTab).GetField("_finopsPvsStatsFilterMgr", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tab)!;
            var empty = Activator.CreateInstance(typeof(List<>).MakeGenericType(manager.GetType().GetGenericArguments()[0]))!;
            manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [empty]);
            ((FrameworkElement)tab.FindName("FinOpsNoPvsStatsMessage")).Visibility = Visibility.Visible;
            Settle(window);

            return grid.IsVisible || grid.ActualHeight > 0.5
                ? new List<string> { $"the Version Store grid stands {grid.ActualHeight:0} px tall under its one message" }
                : [];
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    [Fact]
    public void TheProvisioningTrend_ShowsTheStolenMemoryThatDecidesADay_AndSaysWhichWindowTheBadgeCovers()
    {
        var problems = StaTestThread.Run(() => WithTheme(() => WithTab(MaximizedTabWidth, 925, (tab, window) =>
        {
            ((FrameworkElement)tab.FindName("FinOpsUtilizationContent")).Visibility = Visibility.Visible;
            ((FrameworkElement)tab.FindName("FinOpsSummaryContent")).Visibility = Visibility.Visible;
            ((FrameworkElement)tab.FindName("FinOpsNoUtilizationMessage")).Visibility = Visibility.Collapsed;
            ((FrameworkElement)tab.FindName("FinOpsProvisioningTrendCard")).Visibility = Visibility.Visible;
            var grid = (DataGrid)tab.FindName("FinOpsProvisioningTrendGrid");
            grid.ItemsSource = TrendRows();
            Reveal(grid);
            Settle(window);
            grid.BringIntoView();
            Settle(window);

            var found = new List<string>();
            var stolenHeader = Descendants(grid).OfType<DataGridColumnHeader>().FirstOrDefault(h => h.Column is not null && Descendants(h).OfType<TextBlock>().Any(t => t.Text == "Stolen Mem %"));
            if (stolenHeader is null)
            {
                found.Add("the trend has no Stolen Mem % column");
            }
            else
            {
                var cells = Descendants(grid).OfType<DataGridCell>().Where(c => c.Column == stolenHeader.Column).Select(c => Descendants(c).OfType<TextBlock>().FirstOrDefault()?.Text).ToList();
                if (!cells.Contains("82.0"))
                {
                    found.Add($"no Stolen Mem % cell reads 82.0 (cells: {string.Join(", ", cells)})");
                }
            }

            var statuses = Descendants(grid).OfType<DataGridCell>().Where(c => PathOf(c.Column) == "StatusDisplay").Select(c => Descendants(c).OfType<TextBlock>().First()).ToList();
            var under = statuses.FirstOrDefault(t => t.Text.StartsWith("UNDER", StringComparison.Ordinal));
            var over = statuses.FirstOrDefault(t => t.Text.StartsWith("OVER", StringComparison.Ordinal));
            if (under is null || over is null)
            {
                found.Add($"the Status cells were not realized ({statuses.Count} seen)");
            }
            else
            {
                var reason = under.ToolTip is ToolTip tip ? WithContext(tip, under).Content as string : under.ToolTip as string;
                if (reason is null || !reason.Contains("stolen", StringComparison.OrdinalIgnoreCase))
                {
                    found.Add($"the UNDER PROVISIONED day's Status gives no reason naming stolen memory (tooltip: '{reason}')");
                }
                if (over.ToolTip is ToolTip overTip ? WithContext(overTip, over).Content is not null : over.ToolTip is not null)
                {
                    found.Add("the OVER PROVISIONED day carries a reason tooltip it has no text for");
                }
            }

            var card = (FrameworkElement)tab.FindName("FinOpsProvisioningTrendCard");
            if (!Descendants(card).OfType<TextBlock>().Select(System.Windows.Automation.AutomationProperties.GetHelpText)
                .Any(t => t.Contains("last 24 hours", StringComparison.Ordinal) && t.Contains("whole day", StringComparison.Ordinal)))
            {
                found.Add("the card does not say that the badge covers the last 24 hours and each row a whole day");
            }
            return found;
        })));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// The walk's first three days: 0.6% to 1.6% average CPU, read UNDER PROVISIONED because 82%, 69% and 63% of memory was stolen. The
    /// stolen share and the reason are set by name, so the rows build whether or not the row type carries them yet; the asserts then
    /// say whether the grid shows them.
    /// </summary>
    private static List<ProvisioningTrendRow> TrendRows()
    {
        var rows = new List<ProvisioningTrendRow>();
        foreach (var (day, cpu, stolen, status) in new[] { (1, 0.6m, 82m, "UNDER_PROVISIONED"), (2, 1.1m, 69m, "UNDER_PROVISIONED"), (3, 1.6m, 63m, "UNDER_PROVISIONED"), (4, 12m, 37m, "OVER_PROVISIONED") })
        {
            var row = new ProvisioningTrendRow { Day = new DateTime(2026, 11, day), AvgCpuPct = cpu, P95CpuPct = cpu + 1, MaxCpuPct = 5, MemoryRatio = 0.3m, Status = status };
            typeof(ProvisioningTrendRow).GetProperty("StolenMemoryPct")?.SetValue(row, stolen);
            typeof(ProvisioningTrendRow).GetProperty("StatusReason")?.SetValue(row, status == "UNDER_PROVISIONED" ? $"Memory is under pressure: stolen memory is {stolen:N0}% of total server memory (threshold: 60%)." : null);
            rows.Add(row);
        }
        return rows;
    }

    /// <summary>
    /// The sentence is seen, not merely laid out: the host's rendered pixels inside the TextBlock's bounds differ between the sentence
    /// shown and hidden. A sentence under an opaque sibling renders the same either way.
    /// </summary>
    private static bool IsSeen(FrameworkElement host, TextBlock sentence)
    {
        var bounds = sentence.TransformToAncestor(host).TransformBounds(new Rect(sentence.RenderSize));
        var shown = Pixels(host, bounds);
        var was = sentence.Visibility;
        sentence.Visibility = Visibility.Hidden;
        host.UpdateLayout();
        var hidden = Pixels(host, bounds);
        sentence.Visibility = was;
        host.UpdateLayout();
        return !shown.AsSpan().SequenceEqual(hidden);
    }

    private static byte[] Pixels(FrameworkElement host, Rect bounds)
    {
        var bitmap = new System.Windows.Media.Imaging.RenderTargetBitmap((int)Math.Ceiling(host.ActualWidth), (int)Math.Ceiling(host.ActualHeight), 96, 96, PixelFormats.Pbgra32);
        bitmap.Render(host);
        var x = Math.Max(0, (int)bounds.X); var y = Math.Max(0, (int)bounds.Y);
        var w = Math.Max(1, Math.Min((int)bounds.Width, bitmap.PixelWidth - x)); var h = Math.Max(1, Math.Min((int)bounds.Height, bitmap.PixelHeight - y));
        var pixels = new byte[w * h * 4];
        bitmap.CopyPixels(new Int32Rect(x, y, w, h), pixels, w * 4, 0);
        return pixels;
    }

    private static ToolTip WithContext(ToolTip tip, FrameworkElement owner)
    {
        tip.DataContext = owner.DataContext;
        return tip;
    }

    /// <summary>Findings long enough that a wide Finding column leaves Est. Savings no room; details long enough to wrap.</summary>
    private static List<RecommendationRow> Recommendations() =>
    [
        new() { Category = "Licensing", Severity = "High", Confidence = "High", Finding = "Enterprise Edition licensed on 32 cores while no Enterprise-only feature has been used in the last 30 days of collection", Detail = "The server reports Enterprise Edition: Core-based Licensing and sys.dm_db_persisted_sku_features lists no feature in any database. Standard Edition covers this workload at its current size, with the 128 GB buffer pool cap and 24 core limit both above what the server uses today, and no partitioning, compression, online index operations or Resource Governor pools were seen in the collected window.", EstMonthlySavings = 4250m },
        new() { Category = "CPU", Severity = "Medium", Confidence = "Medium", Finding = "P95 CPU below 20% for 30 days on a 16 vCore server with 64 GB of memory and no waits on schedulers", Detail = "The 7-day P95 is 14% and the 30-day P95 is 17%. Halving the core count keeps the P95 under 40%, which leaves headroom for month-end batches twice the size of the largest one collected.", EstMonthlySavings = 1100m },
        new() { Category = "Storage", Severity = "Low", Confidence = "High", Finding = "Unused indexes hold 42 GB across three databases", Detail = "Twenty-one indexes with no seeks, scans or lookups since the last restart 61 days ago, each over 500 MB.", EstMonthlySavings = null },
    ];

    private static List<ExpensiveQueryRow> ExpensiveQueries() =>
    [
        new() { DatabaseName = "tenant_a", QueryPreview = "SELECT o.OrderId, o.Total FROM dbo.Orders AS o WHERE o.CustomerId = @c ORDER BY o.Placed DESC", FullQueryText = "SELECT ...", TotalCpuMs = 1_234_567, AvgCpuMsPerExec = 12.34m, TotalReads = 9_876_543, AvgReadsPerExec = 98.7m, Executions = 100_000, MonthlyCostShare = 123.45m },
        new() { DatabaseName = "tenant_b", QueryPreview = "UPDATE dbo.Inventory SET OnHand = OnHand - @q WHERE Sku = @s", FullQueryText = "UPDATE ...", TotalCpuMs = 234_567, AvgCpuMsPerExec = 2.3m, TotalReads = 876_543, AvgReadsPerExec = 8.7m, Executions = 100_000, MonthlyCostShare = 23.45m },
    ];

    /// <summary>Every header of a bound column that has no name, or whose name is cut or ends past the grid's right edge.</summary>
    private static IEnumerable<string> HeadersOutside(string gridName, DataGrid grid, bool reachableByScroll = false)
    {
        var scroller = Descendants(grid).OfType<ScrollViewer>().FirstOrDefault();
        var reach = reachableByScroll && scroller is { ComputedHorizontalScrollBarVisibility: Visibility.Visible } ? scroller.ExtentWidth : grid.ActualWidth;
        var headers = Descendants(grid).OfType<DataGridColumnHeader>().Where(h => h.Column is not null).ToList();
        if (headers.Count == 0)
        {
            yield return $"{gridName}: no column header was realized";
        }

        foreach (var header in headers)
        {
            var name = Descendants(header).OfType<TextBlock>().FirstOrDefault(t => !string.IsNullOrWhiteSpace(t.Text));
            if (name is null)
            {
                yield return $"{gridName}: the column bound to {PathOf(header.Column)} has a header with no name";
            }
            else if (!Whole(name) || Bounds(name, grid).Right > reach + 0.5)
            {
                yield return $"{gridName}: the header '{name.Text}' ends at {Bounds(name, grid).Right:0.#} px in a {grid.ActualWidth:0.#} px wide grid "
                    + $"(row headers {grid.HeadersVisibility}, {grid.RowHeaderWidth:0.#} px; columns {string.Join(", ", grid.Columns.Select(c => $"{PathOf(c)}={c.ActualWidth:0}"))})";
            }
        }
    }

    private static string PathOf(DataGridColumn column) =>
        column is DataGridBoundColumn { Binding: Binding binding } ? binding.Path.Path : column.Header?.ToString() ?? column.DisplayIndex.ToString();

    /// <summary>The realized TextBlocks of the column bound to <paramref name="path"/>.</summary>
    private static IEnumerable<TextBlock> Cells(DataGrid grid, string path) =>
        Descendants(grid).OfType<DataGridCell>()
            .Where(c => PathOf(c.Column) == path)
            .Select(c => Descendants(c).OfType<TextBlock>().FirstOrDefault())
            .Where(t => t is not null && !string.IsNullOrWhiteSpace(t.Text))!;

    private static bool Whole(TextBlock block) => ClippedTextProbe.NaturalWidth(block) <= block.ActualWidth + 1;

    private static Rect Bounds(FrameworkElement element, Visual ancestor) =>
        element.TransformToAncestor(ancestor).TransformBounds(new Rect(element.RenderSize));

    private static IEnumerable<DependencyObject> Descendants(DependencyObject root) => ClippedTextProbe.Descendants(root);

    private static void Settle(Window window) => ClippedTextProbe.Settle(window);

    /// <summary>Selects the sub-tab that holds <paramref name="element"/>: a TabItem's content is laid out only while it is selected.</summary>
    private static void Reveal(FrameworkElement element)
    {
        for (DependencyObject? at = element; at is not null; at = LogicalTreeHelper.GetParent(at))
        {
            if (at is TabItem item && ItemsControl.ItemsControlFromItemContainer(item) is TabControl owner)
            {
                owner.SelectedItem = item;
            }
        }
    }

    private static List<string> WithTab(int width, int height, Func<FinOpsTab, Window, List<string>> body)
    {
        var tab = new FinOpsTab();
        /* The tab is laid out at exactly width x height by a sized host, whatever the screen allows the window itself. */
        var host = new Grid { Width = width, Height = height, HorizontalAlignment = HorizontalAlignment.Left, VerticalAlignment = VerticalAlignment.Top };
        host.Children.Add(tab);
        var window = new Window { Content = host, Width = width, Height = height, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            Settle(window);
            return body(tab, window);
        }
        finally
        {
            window.Close();
        }
    }

    /// <summary>Runs <paramref name="body"/> with the Viewer's dark theme in the application scope, where a control's StaticResource lookups resolve at load.</summary>
    private static T WithTheme<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            return body();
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
