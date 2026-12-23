/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows.Automation;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12805: long panel messages show one sentence, with the whole text kept one hover away.</summary>
public sealed class ShortTextTests
{
    private const string Long = "The collector has not run for db01.example.com on version 16.4 yet. The service sends it each minute once the server answers.";
    private const string First = "The collector has not run for db01.example.com on version 16.4 yet.";

    [Fact]
    public void ALongTextIsCutAtItsFirstSentence_NotAtADotInANameOrVersion() => Assert.Equal(First, ShortText.FirstSentence(Long));

    [Fact]
    public void AShortTextAndOneLongSentenceStayWhole()
    {
        Assert.Equal("Nothing ran. Try later.", ShortText.FirstSentence("Nothing ran. Try later."));
        var one = new string('a', ShortText.PanelMax + 20) + ".";
        Assert.Equal(one, ShortText.FirstSentence(one));
    }

    [Fact]
    public void AnEmptyGridShowsOneSentence_AndKeepsTheWholeTextForTheTooltipAndScreenReader()
    {
        var (shown, tip, help) = StaTestThread.Run(() =>
        {
            var grid = new DataGrid { Name = "Rows" };
            var host = new Grid();
            host.Children.Add(grid);
            EmptyState.Show(grid, true, Long);
            var text = (TextBlock)host.Children[1];
            return (text.Text, (text.ToolTip as TextBlock)?.Text, AutomationProperties.GetHelpText(text));
        });

        Assert.Equal(First, shown);
        Assert.Equal(Long, tip);
        Assert.Equal(Long, help);
    }

    [Fact]
    public void AStoredSweepReasonShowsItsTimeAsTheTabShowsTimes()
    {
        var shown = FleetSweepsRows.LocalTimes("The settle window (service started 2026-12-23T02:51:18.6163775Z).");

        Assert.Equal("The settle window (service started " + FleetSweepsRows.Local("2026-12-23T02:51:18.6163775Z") + ").", shown);
        Assert.DoesNotContain("T02:51:18.6163775Z", shown);
    }
}
