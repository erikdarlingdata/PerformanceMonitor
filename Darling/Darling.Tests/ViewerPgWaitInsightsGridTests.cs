/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12333: the Viewer's Sampled Waits grid shows the Performance Insights rows the web grid shows, and chooses between them and the sampler's the way the web does.
/// Performance Insights answers a window when its page holds a row, else the sampler answers, and the two are never added.
/// </summary>
public sealed class ViewerPgWaitInsightsGridTests
{
    private static DarlingPgWaitSamplingReader.PgWaitInsightsRow InsightsRow(
        string text, double seconds, long? queryId = null, long? calls = null, long? totalExecMs = null) =>
        new("sql-" + text, text, "IO", "DataFileRead", seconds, queryId, calls, totalExecMs);

    private static DarlingPgWaitSamplingReader.PgWaitSamplingRow SamplerRow(long queryId) => new(
        EventType: "Lock",
        Event: "relation",
        QueryId: queryId,
        SampleCount: 5,
        EstimatedWaitMs: 5_000,
        BackendCount: 1,
        CounterReset: false,
        CaptureTime: new DateTime(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc));

    [Fact]
    public void InsightsRowsInTheWindow_ChooseTheInsightsColumns_AndDropTheSamplersRows()
    {
        var page = new DarlingPgWaitSamplingReader.PgWaitInsightsPage(
            [InsightsRow("select 1", 30, queryId: 111, calls: 7, totalExecMs: 900), InsightsRow("select 2", 10, queryId: 222, calls: 3, totalExecMs: 50)], 40);

        var view = PgDisplay.WaitSamplingGridFor(page, [SamplerRow(1), SamplerRow(2), SamplerRow(3)]);

        Assert.True(view.FromInsights);
        Assert.Empty(view.SamplerRows);
        Assert.Equal(2, view.InsightsRows.Count);
        Assert.Equal(40, view.InsightsTotalSessionSeconds);
        var first = view.InsightsRows[0];
        Assert.Equal("select 1", first.Statement);
        Assert.Equal(111, first.QueryId);
        Assert.Equal("111", first.QueryIdText);
        Assert.Equal("IO", first.EventType);
        Assert.Equal("DataFileRead", first.Event);
        Assert.Equal(30, first.SessionSeconds);
        Assert.Equal(75.0, first.PctOfLoad);
        Assert.Equal(7, first.Calls);
        Assert.Equal(900, first.TotalExecMs);
        Assert.Equal(25.0, view.InsightsRows[1].PctOfLoad);
    }

    [Fact]
    public void NoInsightsRowsInTheWindow_ChooseTheSampler()
    {
        var empty = new DarlingPgWaitSamplingReader.PgWaitInsightsPage([], 0);

        var view = PgDisplay.WaitSamplingGridFor(empty, [SamplerRow(1), SamplerRow(2)]);

        Assert.False(view.FromInsights);
        Assert.Empty(view.InsightsRows);
        Assert.Equal(2, view.SamplerRows.Count);
        Assert.False(PgDisplay.WaitInsightsAnswers(empty));
    }

    [Fact]
    public void AnInsightsRowWithoutStats_ShowsBlankFigures_NeverZero()
    {
        /* A synthetic pi- id has no queryid and no statement stats, and a real id the stats did not hold has none of calls and total exec. */
        var page = new DarlingPgWaitSamplingReader.PgWaitInsightsPage(
            [InsightsRow("synthetic", 5), InsightsRow("unheld", 5, queryId: 333)], 10);

        var view = PgDisplay.WaitSamplingGridFor(page, []);

        Assert.True(view.FromInsights);
        var synthetic = view.InsightsRows[0];
        Assert.Null(synthetic.QueryId);
        Assert.Equal("—", synthetic.QueryIdText);
        Assert.Null(synthetic.Calls);
        Assert.Null(synthetic.TotalExecMs);
        var unheld = view.InsightsRows[1];
        Assert.Equal(333, unheld.QueryId);
        Assert.Null(unheld.Calls);
        Assert.Null(unheld.TotalExecMs);
    }

    [Fact]
    public void AWindowWithNoLoad_ShowsZeroPercent_NotADivideByZero()
    {
        var page = new DarlingPgWaitSamplingReader.PgWaitInsightsPage([InsightsRow("idle", 0)], 0);

        var view = PgDisplay.WaitSamplingGridFor(page, []);

        Assert.Equal(0, Assert.Single(view.InsightsRows).PctOfLoad);
    }

    [Fact]
    public void TheNoteNamesTheSource()
    {
        var note = PgDisplay.WaitInsightsSummary(2, 40);

        Assert.StartsWith("2 statement waits from AWS Performance Insights, 40.0 session-seconds of load in the window.", note, StringComparison.Ordinal);
    }
}
