/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows.Automation;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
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

    [Fact]
    public void ANotesWarningIsInTheSentenceThatStaysOnScreen()
    {
        static string Shown(string note) => ShortText.FirstSentence(note);

        Assert.Contains("max_connections", Shown(PgDisplay.ServerConfigNote(12, ["max_connections", "shared_buffers"])), StringComparison.Ordinal);
        Assert.StartsWith("3 of 9 rows have no usable estimate", Shown(PgDisplay.TableBloatNote(9, 3)), StringComparison.Ordinal);
        Assert.Contains("2 missing from some samples", Shown(PgDisplay.ReplicationStatsNote(3, 2, 1024)), StringComparison.Ordinal);
        Assert.Contains("5 with every worker busy", Shown(PgDisplay.AutovacuumWorkersNote("1 worker running in the newest sample, longest first", "60 samples in the window, 5 with every worker busy (peak 3 at once)", 5)), StringComparison.Ordinal);

        var partial = new PgColumnStatsCoverageVerdict(PgColumnStatsCoverageArm.PartialVisibility, "Counts.", "Partial.");
        Assert.Contains("some tables are missing", Shown(PgDisplay.ColumnStatsNote(40, 4, partial)), StringComparison.Ordinal);
        var hidden = new PgColumnStatsCoverageVerdict(PgColumnStatsCoverageArm.StatisticsNotVisible, "Tables at or above the 128 page floor in the last day: 14.", "The privilege filter.");
        Assert.Equal("The monitoring login cannot read the column statistics of these tables.", Shown(PgDisplay.ColumnStatsNote(0, 0, hidden)));
    }
}
