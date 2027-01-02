/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Automation.Peers;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11229: what UI Automation reads for the item lists that set no accessible name on their items, rendered on the shared STA thread.
/// WPF names a list item from its container, else from the item's <c>ToString()</c>, which for these view models is the type name. Each
/// test builds one window or control, gives the list its items, and reads the name of every item in the list's own automation peer.
/// An item reads as the text a sighted user sees on it, and never as a type name or record text.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerListItemNamesRenderTests
{
    /// <summary>The names UI Automation gives the items of <paramref name="list"/>, read from the list's own peer.</summary>
    private static List<string> NamesOf(ItemsControl list)
    {
        var peer = UIElementAutomationPeer.CreatePeerForElement(list);
        return (peer.GetChildren() ?? new List<AutomationPeer>()).OfType<ItemAutomationPeer>().Select(p => p.GetName()).ToList();
    }

    private static IEnumerable<T> Descendants<T>(DependencyObject parent) where T : DependencyObject
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(parent); i++)
        {
            var child = VisualTreeHelper.GetChild(parent, i);
            if (child is T match)
            {
                yield return match;
            }

            foreach (var nested in Descendants<T>(child))
            {
                yield return nested;
            }
        }
    }

    /// <summary>Every list nested under <paramref name="root"/> whose items are <typeparamref name="TItem"/>, with the names of its items.</summary>
    private static List<string> NestedNames<TItem>(DependencyObject root) =>
        Descendants<ItemsControl>(root)
            .Where(l => l.Items.Count > 0 && l.Items.Cast<object>().All(i => i is TItem))
            .SelectMany(NamesOf)
            .ToList();

    /// <summary>Selects every tab on the way up from <paramref name="element"/>, so the content of a sub-tab is built.</summary>
    private static void Reveal(DependencyObject element)
    {
        for (DependencyObject? up = element; up is not null; up = LogicalTreeHelper.GetParent(up))
        {
            if (up is TabItem tabItem)
            {
                tabItem.IsSelected = true;
            }
        }
    }

    private static void LayOut(FrameworkElement root, double width = 1000, double height = 900)
    {
        root.Measure(new Size(width, height));
        root.Arrange(new Rect(0, 0, width, height));
        root.UpdateLayout();
    }

    private static void AssertReads(IEnumerable<string> expected, List<string> actual)
    {
        Assert.Equal(expected, actual);
        foreach (var name in actual)
        {
            Assert.False(string.IsNullOrWhiteSpace(name), "an item has no name");
            Assert.True(!name.Contains('{') && !name.Contains("Key =", StringComparison.Ordinal) && !name.Contains("PerformanceMonitor.", StringComparison.Ordinal)
                    && !name.EndsWith("View", StringComparison.Ordinal) && !name.EndsWith("Row", StringComparison.Ordinal) && !name.EndsWith("Card", StringComparison.Ordinal),
                "an item reads as a type name or record text: '" + name + "'");
        }
    }

    /// <summary>
    /// Runs <paramref name="body"/> with the Viewer's dark theme and the shared styles merged into the application, as App does, since the
    /// dialog, the FinOps tab and the shell look their styles up by key. The shell's constructor seeds the process-wide time display mode, which is put back.
    /// </summary>
    private static T WithTheme<T>(Func<T> body)
    {
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        };
        foreach (var dictionary in added)
        {
            app.Resources.MergedDictionaries.Add(dictionary);
        }

        try
        {
            return body();
        }
        finally
        {
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Remove(dictionary);
            }

            ViewerTimeHelper.CurrentDisplayMode = mode;
        }
    }

    [Fact]
    public void AlertDetailWindow_DetailItemsReadAsTheirHeadings_AndFieldRowsAsLabelAndValue()
    {
        var (items, fields) = StaTestThread.Run(() =>
        {
            var row = new ViewerAlertRow
            {
                AlertTime = new DateTime(2026, 10, 15, 9, 0, 0),
                ServerName = "SQL01",
                MetricName = "Blocking Detected",
                CurrentValue = 98,
                ThresholdValue = 1,
                AlertSent = true,
                NotificationType = "Email",
                Muted = false,
                ContextJson = AlertContextSerializer.Serialize(new AlertContext
                {
                    Details = new List<AlertDetailItem>
                    {
                        new() { Heading = "Blocking Chain 1", Fields = new List<(string Label, string Value)> { ("Database", "Tenant1"), ("Blocked Query", "EXEC dbo.Receive") } },
                        new() { Heading = "Blocking Chain 2", Fields = new List<(string Label, string Value)> { ("Database", "Tenant2") } },
                    }
                })
            };
            var window = new AlertDetailWindow(row);
            LayOut((FrameworkElement)window.Content);
            return (NamesOf(window.DetailItems), NestedNames<AlertDetailWindow.FieldView>(window.DetailItems));
        });

        AssertReads(new[] { "Blocking Chain 1", "Blocking Chain 2" }, items);
        AssertReads(new[] { "Database: Tenant1", "Blocked Query: EXEC dbo.Receive", "Database: Tenant2" }, fields);
    }

    [Fact]
    public void AvailabilityGroupsTab_CardsReadAsGroupAndBand_AndReplicaChipsAsServerAndRole()
    {
        var (cards, replicas, expectedCards, expectedReplicas) = StaTestThread.Run(() =>
        {
            var replicaRows = new List<AgTopologyReplicaRow>();
            foreach (var (agName, node) in new[] { ("AG0", "NODE0"), ("AG1", "NODE1") })
            {
                foreach (var (name, role) in new[] { (node + "_A", "PRIMARY"), (node + "_B", "SECONDARY") })
                {
                    replicaRows.Add(new AgTopologyReplicaRow
                    {
                        ServerId = node == "NODE0" ? 0 : 1,
                        ServerName = node,
                        CollectionTime = new DateTime(2026, 9, 25, 12, 0, 0),
                        AgName = agName,
                        ReplicaServerName = name,
                        RoleDesc = role,
                        OperationalStateDesc = "ONLINE",
                        ConnectedStateDesc = "CONNECTED",
                        RecoveryHealthDesc = "ONLINE",
                        SynchronizationHealthDesc = "HEALTHY",
                        AvailabilityModeDesc = "SYNCHRONOUS_COMMIT",
                        FailoverModeDesc = "AUTOMATIC",
                    });
                }
            }

            var topology = AgTopology.BuildCards(replicaRows, new List<AgTopologyDatabaseRow>());
            var tab = new AvailabilityGroupsTab();
            tab.Render(topology);
            var list = (ItemsControl)tab.FindName("AgCards")!;
            LayOut(tab);
            return (NamesOf(list), NestedNames<AgTopologyReplica>(list),
                topology.Select(c => c.AgNameDisplay + ", " + c.SeverityLabel).ToList(),
                topology.SelectMany(c => c.Replicas).Select(r => r.NameDisplay + ", " + r.RoleDisplay).ToList());
        });

        Assert.Equal(2, expectedCards.Count);
        AssertReads(expectedCards, cards);
        AssertReads(expectedReplicas, replicas);
    }

    [Fact]
    public void ExcludedDatabasesDialog_RowsReadAsTheDatabaseNameTheCheckboxShows()
    {
        var names = StaTestThread.Run(() => WithTheme(() =>
        {
            var dialog = new ExcludedDatabasesDialog(
                new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"), new MonitoredServerRow(), "test");
            var list = (ItemsControl)dialog.FindName("DatabasesItemsControl")!;
            list.ItemsSource = ExcludedDatabasesDialog.BuildDatabaseItems(new[] { "Prod_Reporting", "Sales" }, new[] { "Sales" });
            LayOut((FrameworkElement)dialog.Content);
            return NamesOf(list);
        }));

        AssertReads(new[] { "Prod_Reporting", "Sales" }, names);
    }

    [Fact]
    public void ExcludedDatabasesDialog_ANameWiderThanTheRow_IsTrimmed_AndItsTooltipHoldsTheWholeName()
    {
        var longName = "Reporting_" + new string('W', 110) + "_2026";
        var (trimming, tip, shownWidth, fullWidth) = StaTestThread.Run(() => WithTheme(() =>
        {
            var dialog = new ExcludedDatabasesDialog(
                new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"), new MonitoredServerRow(), "test");
            var list = (ItemsControl)dialog.FindName("DatabasesItemsControl")!;
            list.ItemsSource = ExcludedDatabasesDialog.BuildDatabaseItems(new[] { longName }, Array.Empty<string>());
            LayOut((FrameworkElement)dialog.Content, 484, 480);
            var text = Descendants<TextBlock>(list).Single(t => t.Text == longName);
            var natural = new TextBlock { Text = longName, FontFamily = text.FontFamily, FontSize = text.FontSize };
            natural.Measure(new Size(double.PositiveInfinity, double.PositiveInfinity));
            return (text.TextTrimming, text.ToolTip as string, text.ActualWidth, natural.DesiredSize.Width);
        }));

        Assert.True(shownWidth > 0 && shownWidth < 484 && fullWidth > 484, $"the row gives the name {shownWidth} of {fullWidth}");
        Assert.Equal(TextTrimming.CharacterEllipsis, trimming);
        Assert.Equal(longName, tip);
    }

    [Fact]
    public void FinOpsTab_DatabaseSizeBarsReadAsTheDatabaseAndItsSizeLabel()
    {
        var (names, expected) = StaTestThread.Run(() => WithTheme(() =>
        {
            var tab = new FinOpsTab();
            ((FrameworkElement)tab.FindName("FinOpsSummaryContent")!).Visibility = Visibility.Visible; // collapsed until a read answers
            var list = (ItemsControl)tab.FindName("FinOpsDbSizeChart")!;
            var rows = new List<DatabaseSizeSummaryRow>
            {
                new() { DatabaseName = "Sales", TotalMb = 2048, UsedMb = 1024 },
                new() { DatabaseName = "Archive", TotalMb = 512, UsedMb = null },
            };
            list.ItemsSource = rows;
            Reveal(list);
            LayOut(tab);
            return (NamesOf(list), rows.Select(r => r.DatabaseName + ", " + r.SizeLabel).ToList());
        }));

        AssertReads(expected, names);
    }

    [Fact]
    public void MainWindow_TagPillsReadAsTheirNames_AndRecommendationSectionsAndCardsAsTheirHeadings()
    {
        var (pills, sections, cards, expectedSections, expectedCards) = StaTestThread.Run(() => WithTheme(() =>
        {
            var shell = new MainWindow();

            /* The Overview card template is inline in the shell, so a list of its own takes the shell's template and renders it. */
            var overview = (ItemsControl)shell.FindName("OverviewItemsControl")!;
            var cardList = new ItemsControl
            {
                ItemTemplate = overview.ItemTemplate,
                ItemsSource = new[]
                {
                    new ServerSummaryItem { TagPills = new[] { new ServerTagPill("PROD", null), new ServerTagPill("Tier 1", null) } },
                },
            };

            /* The recommendation templates sit in the Recommendations tab's resources, which the host window needs for their lookups. */
            var recoTab = (TabItem)shell.FindName("RecommendationsTab")!;
            var view = RecommendationsViewModel.FromFindings(
                new List<ViewerFindingRow> { FindingRow(1.8, "Plan cache bloat", "inc-A"), FindingRow(1.2, "Memory pressure", "inc-B") }, "SQL2022");
            var real = (ItemsControl)shell.FindName("RecommendationsSectionsList")!;
            var sectionList = new ItemsControl { ItemTemplate = real.ItemTemplate, ItemContainerStyle = real.ItemContainerStyle, ItemsSource = view.Sections };

            var host = new StackPanel();
            foreach (System.Collections.DictionaryEntry entry in recoTab.Resources)
            {
                host.Resources[entry.Key] = entry.Value;
            }

            host.Children.Add(cardList);
            host.Children.Add(sectionList);
            var window = new Window { Content = host, Width = 1000, Height = 900 };
            StaTestThread.Settle(window);
            var found = (NestedNames<ServerTagPill>(cardList), NamesOf(sectionList), NestedNames<RecommendationCardViewModel>(sectionList),
                view.Sections.Select(s => s.Header).ToList(), view.Sections.SelectMany(s => s.Cards).Select(c => c.SeverityLabel + ": " + c.Title).ToList());
            window.Close();
            return found;
        }));

        Assert.True(expectedSections.Count > 0 && expectedCards.Count > 0, "the findings gave no section or card");
        AssertReads(new[] { "PROD", "Tier 1" }, pills);
        AssertReads(expectedSections, sections);
        AssertReads(expectedCards, cards);
    }

    [Fact]
    public void PerformanceCalendar_DayCellsReadAsTheirDate_WithTheBandLabelWhenTheyShowOne()
    {
        var (names, expected) = StaTestThread.Run(() =>
        {
            var calendar = new PerformanceCalendar { DisplayMonth = new DateTime(2026, 10, 1), Days = Array.Empty<PerformanceCalendarDay>() };
            var list = (ItemsControl)calendar.FindName("DayCells")!;
            LayOut(calendar, 700, 600);
            return (NamesOf(list), list.Items.Cast<PerformanceCalendarCell>().Select(c => c.Date.ToString("D") + (c.BandLabel.Length > 0 ? ", " + c.BandLabel : "")).ToList());
        });

        Assert.True(expected.Count >= 28, "the calendar built no day cells");
        AssertReads(expected, names);
    }

    [Fact]
    public void MetricBarCards_RowsReadAsTheirLabelAndValueText()
    {
        var names = StaTestThread.Run(() =>
        {
            var cards = new MetricBarCards
            {
                Items = new[]
                {
                    new MetricBarItem { Label = "Sales", Value = 30, Maximum = 100, ValueText = "30%" },
                    new MetricBarItem { Label = "Archive", Value = 10, Maximum = 100, ValueText = "10%" },
                },
            };
            LayOut(cards, 500, 200);
            return NamesOf(((Panel)cards.Content).Children.OfType<ItemsControl>().Single());
        });

        AssertReads(new[] { "Sales, 30%", "Archive, 10%" }, names);
    }

    private static ViewerFindingRow FindingRow(double severity, string title, string incidentId)
    {
        var finding = new AnalysisFinding
        {
            FindingId = 1,
            AnalysisTime = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc),
            ServerId = 1,
            ServerName = "SQL2022",
            Severity = severity,
            Confidence = 0.9,
            Category = "memory",
            StoryPath = "a -> b",
            StoryPathHash = "hash-" + title,
            StoryText = "",
            RootFactKey = "FACT",
            IncidentId = incidentId,
            FactCount = 1,
        };
        return new ViewerFindingRow
        {
            SeverityBand = ViewerDataService.SeverityBand(severity),
            RawSeverity = severity,
            Title = title,
            Category = "memory",
            DatabaseName = "",
            Finding = finding,
        };
    }
}
