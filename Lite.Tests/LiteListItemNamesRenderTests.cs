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
using System.Windows;
using System.Windows.Automation.Peers;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Analysis.Recommendations;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11229: what UI Automation reads for the items of Lite's item lists, rendered in a window on an STA thread with the accessible name
/// handlers on (<see cref="AccessibleNames.Register"/>, as App does). An item with no name of its own reads as its type name, or as a
/// record's type, fields and braces. Each list's items read as the text a sighted user sees on them.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class LiteListItemNamesRenderTests
{
    private static IEnumerable<DependencyObject> Descendants(DependencyObject root)
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(root); i++)
        {
            var child = VisualTreeHelper.GetChild(root, i);
            yield return child;
            foreach (var deeper in Descendants(child))
            {
                yield return deeper;
            }
        }
    }

    /// <summary>The item lists inside <paramref name="root"/> whose items are of type <typeparamref name="T"/>, in tree order.</summary>
    private static List<ItemsControl> ListsOf<T>(DependencyObject root) =>
        Descendants(root).OfType<ItemsControl>().Where(l => l is not DataGrid && l.ItemsSource is IEnumerable<T>).ToList();

    private static void Collect(AutomationPeer peer, List<AutomationPeer> into)
    {
        if (peer is ItemAutomationPeer and not DataGridItemAutomationPeer)
        {
            into.Add(peer);
            return;
        }

        foreach (var child in peer.GetChildren() ?? new List<AutomationPeer>())
        {
            Collect(child, into);
        }
    }

    /// <summary>The names UI Automation gives the items of <paramref name="list"/>, read from the list's own peer. A nested list's items are not its own.</summary>
    private static List<string> ItemNames(ItemsControl list)
    {
        var items = new List<AutomationPeer>();
        Collect(UIElementAutomationPeer.CreatePeerForElement(list), items);
        return items.Select(p => p.GetName()).ToList();
    }

    private static List<string> ItemNames(IEnumerable<ItemsControl> lists) => lists.SelectMany(ItemNames).ToList();

    private static void AssertReadAsText(IReadOnlyList<string> expected, IReadOnlyList<string> actual, string what)
    {
        Assert.True(actual.Count > 0, what + ": no item peers were found, so no item was checked");
        Assert.Equal(expected, actual);
        foreach (var name in actual)
        {
            Assert.False(string.IsNullOrWhiteSpace(name), what + ": an item has no name");
            Assert.True(!name.Contains('{') && !name.Contains("PerformanceMonitor", StringComparison.Ordinal),
                what + ": an item reads as type or record text: '" + name + "'");
        }
    }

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

    private static Window Open(object content)
    {
        var window = new Window { Content = content, Width = 1400, Height = 900, Left = 0, Top = 0 };
        DialogWalkTestHost.Show(window);
        return window;
    }

    private static List<AgTopologyCard> Topology()
    {
        var at = new DateTime(2026, 12, 1, 12, 0, 0);
        var replicas = new List<AgTopologyReplicaRow>();
        var databases = new List<AgTopologyDatabaseRow>();
        foreach (var ag in new[] { "SalesAg", "ReportingAg" })
        {
            for (var r = 0; r < 2; r++)
            {
                replicas.Add(new AgTopologyReplicaRow
                {
                    ServerId = 1, ServerName = "node-a", CollectionTime = at, AgName = ag, ReplicaServerName = "node-" + ag + "-" + r,
                    RoleDesc = r == 0 ? "PRIMARY" : "SECONDARY", OperationalStateDesc = "ONLINE", ConnectedStateDesc = "CONNECTED",
                    RecoveryHealthDesc = "ONLINE", SynchronizationHealthDesc = "HEALTHY", AvailabilityModeDesc = "SYNCHRONOUS_COMMIT",
                    FailoverModeDesc = "AUTOMATIC", IsLocal = r == 0,
                });
            }

            databases.Add(new AgTopologyDatabaseRow
            {
                ServerId = 1, ServerName = "node-a", CollectionTime = at, AgName = ag, DatabaseName = "db-" + ag, ReplicaServerName = "node-" + ag + "-0",
                SynchronizationStateDesc = "SYNCHRONIZED", AvailabilityModeDesc = "SYNCHRONOUS_COMMIT", IsSuspended = false,
            });
        }

        return AgTopology.BuildCards(replicas, databases);
    }

    [Fact]
    public void TheAvailabilityGroupCards_AndTheirReplicaChips_ReadAsTheirText()
    {
        var (cards, chips, topology) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            var tab = new AvailabilityGroupsTab();
            var list = Topology();
            tab.Render(list);
            var window = Open(tab);
            try
            {
                return (ItemNames(tab.AgCards), ItemNames(ListsOf<AgTopologyReplica>(tab)), list);
            }
            finally
            {
                window.Close();
            }
        }));

        AssertReadAsText(topology.Select(c => $"{c.AgNameDisplay}, {c.SeverityLabel}, {c.PrimaryDisplay}").ToList(), cards, "the AG cards");
        AssertReadAsText(
            topology.SelectMany(c => c.Replicas).Select(r => $"{r.RoleDisplay} {r.LocalDisplay} {r.NameDisplay}, {r.StateDisplay}, {r.ModeDisplay}").ToList(),
            chips, "the replica chips");
    }

    [Fact]
    public void TheFinOpsDatabaseSizeBars_ReadAsTheDatabaseAndItsSize()
    {
        var names = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            var tab = new FinOpsTab();
            var window = Open(tab);
            try
            {
                ((FrameworkElement)tab.FindName("SummaryContent")).Visibility = Visibility.Visible; // collapsed until a read answers
                var chart = (ItemsControl)tab.FindName("DbSizeChart");
                Reveal(chart);
                chart.ItemsSource = new[]
                {
                    new DatabaseSizeSummaryRow { DatabaseName = "SalesDb", TotalMb = 2048, UsedMb = 1536 },
                    new DatabaseSizeSummaryRow { DatabaseName = "ArchiveDb", TotalMb = 512, UsedMb = null },
                };
                StaTestThread.Settle(window);
                return ItemNames(chart);
            }
            finally
            {
                window.Close();
            }
        }));

        AssertReadAsText(new[] { "SalesDb, 1,536 / 2,048 MB", "ArchiveDb, used size not collected / 512 MB" }, names, "the database size bars");
    }

    [Fact]
    public void TheRecommendationSections_AndTheirCards_ReadAsTheirText()
    {
        var (sections, cards, expectedCards) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            var tab = new RecommendationsTab();
            var window = Open(tab);
            try
            {
                var critical = new[]
                {
                    new LiteRecommendationCardViewModel(new LiteRecommendationItem
                    {
                        Severity = LiteRecommendationSeverity.Critical, Database = "orders", Title = "Memory grants are queuing",
                        AdviceText = "Lower the grant cap for the reporting workload.",
                    }),
                    new LiteRecommendationCardViewModel(new LiteRecommendationItem
                    {
                        Severity = LiteRecommendationSeverity.Critical, Title = "Log file is nearly full", AdviceText = "Take a log backup.",
                    }),
                };
                var info = new[]
                {
                    new LiteRecommendationCardViewModel(new LiteRecommendationItem
                    {
                        Severity = LiteRecommendationSeverity.Info, Title = "Statistics are stale", AdviceText = "Update statistics on the busiest tables.",
                    }),
                };
                var list = (ItemsControl)tab.FindName("SectionsList");
                ((UIElement)tab.FindName("SectionsScroll")).Visibility = Visibility.Visible;
                list.ItemsSource = new[]
                {
                    new LiteRecommendationSectionViewModel(LiteRecommendationSeverity.Critical, critical, true),
                    new LiteRecommendationSectionViewModel(LiteRecommendationSeverity.Info, info, true),
                };
                StaTestThread.Settle(window);
                var expected = critical.Concat(info)
                    .Select(c => string.Join(". ", new[] { c.SeverityLabel, c.HasDatabase ? c.DatabaseBracketed : "", c.Title, c.AdviceText ?? "" }.Where(p => p.Length > 0)))
                    .ToList();
                return (ItemNames(list), ItemNames(ListsOf<LiteRecommendationCardViewModel>(tab)), expected);
            }
            finally
            {
                window.Close();
            }
        }));

        AssertReadAsText(new[] { "Critical (2)", "Info (1)" }, sections, "the recommendation sections");
        AssertReadAsText(expectedCards, cards, "the recommendation cards");
    }

    [Fact]
    public void TheOverviewCardTagPills_ReadAsTheirTagNames()
    {
        var names = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            var item = new ServerSummaryItem
            {
                DisplayName = "tagged-card", ServerName = "tagged-card", IsOnline = true,
                TagPills = new[] { new ServerTagPill("BULK", null), new ServerTagPill("PROD", null) },
            };
            var card = new ServerOverviewCard { DataContext = item };
            var window = Open(new StackPanel { Children = { card } });
            try
            {
                return ItemNames(ListsOf<ServerTagPill>(card));
            }
            finally
            {
                window.Close();
            }
        }));

        AssertReadAsText(new[] { "BULK", "PROD" }, names, "the tag pills");
    }

    [Fact]
    public void TheAlertDetailSections_AndTheirFieldRows_ReadAsTheirText()
    {
        var (sections, fields) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            /* The window's field style (SelectableValueText) is declared in App.xaml, which a test has no copy of: a plain TextBox style stands in for it. */
            var app = Application.Current!;
            var shared = new ResourceDictionary { ["SelectableValueText"] = new Style(typeof(TextBox)) };
            app.Resources.MergedDictionaries.Add(shared);
            var row = new AlertHistoryRow { AlertTime = DateTime.UtcNow.AddHours(-1), ServerId = 1, ServerName = "example-sql-01", StoredServerName = "example-sql-01", MetricName = "CPU" };
            var window = new AlertDetailWindow(row);
            try
            {
                var advice = new AlertDetailWindow.DetailItemView { Heading = "What to do", Body = "Look at the busiest query first." };
                var drill = new AlertDetailWindow.DetailItemView { Heading = "Drill-down" };
                drill.Fields.Add(new AlertDetailWindow.FieldView { Label = "Blocked sessions", Value = "4" });
                drill.Fields.Add(new AlertDetailWindow.FieldView { Label = "Longest wait", Value = "38 s" });
                var list = (ItemsControl)window.FindName("DetailItems");
                list.ItemsSource = new[] { advice, drill };
                ((UIElement)window.FindName("DetailItemsScroll")).Visibility = Visibility.Visible;
                ((UIElement)window.FindName("DetailPanel")).Visibility = Visibility.Visible;
                window.Width = 1000;
                window.Height = 900;
                DialogWalkTestHost.Show(window);
                return (ItemNames(list), ItemNames(ListsOf<AlertDetailWindow.FieldView>(window)));
            }
            finally
            {
                window.Close();
                app.Resources.MergedDictionaries.Remove(shared);
            }
        }));

        AssertReadAsText(new[] { "What to do", "Drill-down" }, sections, "the alert detail sections");
        AssertReadAsText(new[] { "Blocked sessions: 4", "Longest wait: 38 s" }, fields, "the alert detail field rows");
    }

    [Fact]
    public void TheExcludedDatabasesRows_ReadAsTheDatabaseNames()
    {
        var dir = DialogWalkTestHost.ScratchDir("ListItemNames");
        try
        {
            var names = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                AccessibleNames.Register();
                var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql-reporting-02.corp.example", DisplayName = "Reporting replica", IsEnabled = true };
                var dialog = new ExcludedDatabasesDialog(new ServerManager(dir), server);
                /* The dialog's content in a host window: the dialog itself stays unshown, so its Loaded handler never reaches for the server. */
                var list = (ItemsControl)dialog.FindName("DatabasesItemsControl");
                var root = (FrameworkElement)dialog.Content;
                dialog.Content = null;
                list.ItemsSource = new[]
                {
                    new DatabaseExclusionItem { Name = "Prod_Reporting", DisplayName = "Prod_Reporting" },
                    new DatabaseExclusionItem { Name = "Staging", DisplayName = "Staging", IsExcluded = true },
                };
                var window = Open(root);
                try
                {
                    return ItemNames(list);
                }
                finally
                {
                    window.Close();
                }
            }));

            AssertReadAsText(new[] { "Prod_Reporting", "Staging" }, names, "the excluded database rows");
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }

    [Fact]
    public void AnExcludedDatabaseNameWiderThanTheRow_IsTrimmed_AndItsTooltipShowsOnADisabledRow()
    {
        var dir = DialogWalkTestHost.ScratchDir("LongDatabaseName");
        try
        {
            var longName = "Reporting_" + new string('W', 110) + "  (missing)";
            var (trimming, tip, onDisabled, shownWidth, fullWidth) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql-reporting-02.corp.example", DisplayName = "Reporting replica", IsEnabled = true };
                var dialog = new ExcludedDatabasesDialog(new ServerManager(dir), server);
                var list = (ItemsControl)dialog.FindName("DatabasesItemsControl");
                list.ItemsSource = new[] { new DatabaseExclusionItem { Name = longName, DisplayName = longName, IsExcluded = true, IsEnabled = false } };
                var root = (FrameworkElement)dialog.Content;
                root.Measure(new Size(484, 460));
                root.Arrange(new Rect(0, 0, 484, 460));
                root.UpdateLayout();
                var text = Descendants(list).OfType<TextBlock>().Single(t => t.Text == longName);
                var natural = new TextBlock { Text = longName, FontFamily = text.FontFamily, FontSize = text.FontSize };
                natural.Measure(new Size(double.PositiveInfinity, double.PositiveInfinity));
                return (text.TextTrimming, text.ToolTip as string, !text.IsEnabled && ToolTipService.GetShowOnDisabled(text), text.ActualWidth, natural.DesiredSize.Width);
            }));

            Assert.True(shownWidth > 0 && shownWidth < 484 && fullWidth > 484, $"the row gives the name {shownWidth} of {fullWidth}");
            Assert.Equal(TextTrimming.CharacterEllipsis, trimming);
            Assert.Equal(longName, tip);
            Assert.True(onDisabled, "a disabled row does not show the tooltip");
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }

    [Fact]
    public void TheInvestigationReports_ReadAsTheirHeadingLine_NotAsRecordText()
    {
        var names = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            AccessibleNames.Register();
            /* The window's content in a host window, with no store behind the reader: the window itself stays unshown, so its list read never runs. */
            var source = new InvestigationsWindow(new InvestigationPanelReader(null!));
            var list = (ItemsControl)source.FindName("ReportsList");
            var root = (FrameworkElement)source.Content;
            source.Content = null;
            list.ItemsSource = new[]
            {
                new InvestigationPanelReport("agent-a", "2026-12-01 10:00", "blocking", true, "Summary text", "Root cause text", "Evidence text"),
                new InvestigationPanelReport("agent-b", "2026-12-01 11:30", "inconclusive", false, "Other summary", "Other cause", "Other evidence"),
            };
            var window = Open(root);
            try
            {
                return ItemNames(list);
            }
            finally
            {
                window.Close();
            }
        }));

        AssertReadAsText(
            new[]
            {
                "Agent agent-a reported 2026-12-01 10:00, verdict blocking, root cause found: True",
                "Agent agent-b reported 2026-12-01 11:30, verdict inconclusive, root cause found: False",
            },
            names, "the investigation reports");
    }
}
