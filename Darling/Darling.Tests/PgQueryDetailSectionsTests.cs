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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12273: the text of each part of the PostgreSQL query detail window. A part whose status is not ok shows its message and no grid, a negative
/// 19-digit queryid stays text, and a cut database list says how many of how many. Pure: no WPF is loaded.
/// </summary>
public sealed class PgQueryDetailSectionsTests
{
    /// <summary>The smallest int64 queryid that is still 19 digits: a double would round it.</summary>
    private const string NegativeId = "-9223372036854775807";

    private static readonly DateTime Start = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static DarlingPgStatementReader.PgStatementRow Row(long queryId, long databaseId) =>
        new(queryId, databaseId, 10, 500, 20, 90, 1, 2, null, null, 3, 4, null, null, DatabaseName: $"db{databaseId}");

    private static PgQueryDetailPart<T> Part<T>(string status, string? message, T value) => new(status, message, value);

    /// <summary>A detail whose every part is <paramref name="status"/> and says <paramref name="message"/>, with no value behind it.</summary>
    private static PgQueryDetail AllParts(string status, string? message, long queryId = 42) => new(
        queryId, null, Start, Start.AddHours(1), 5, status, message, null, null, false, [], 0,
        Part<(IReadOnlyList<DarlingPgTrendReader.PgQueryDurationTrendPoint>, IReadOnlyList<DarlingPgTrendReader.PgQueryResourceBucket>)>(status, message, ([], [])),
        Part<PgQueryDetailWaits?>(status, message, null),
        Part<PgQueryDetailKcache?>(status, message, null),
        Part<IReadOnlyList<PgQueryDetailPlanShape>>(status, message, []),
        [],
        Part<PgQueryDetailRegression?>(status, message, null),
        Part<IReadOnlyList<DarlingPgPredicateStatsReader.PgPredicateStatRow>>(status, message, []),
        Part<IReadOnlyList<PgQueryDetailFinding>>(status, message, []));

    [Theory]
    [InlineData(PgQueryDetailStatus.Empty)]
    [InlineData(PgQueryDetailStatus.NotCollected)]
    [InlineData(PgQueryDetailStatus.Precondition)]
    [InlineData(PgQueryDetailStatus.Unavailable)]
    [InlineData(PgQueryDetailStatus.Unreadable)]
    public void APartThatIsNotOk_ShowsItsMessageAndNoGrid(string status)
    {
        var message = $"the words for {status}";
        var sections = PgQueryDetailSections.Build(AllParts(status, message));

        Assert.NotEmpty(sections);
        foreach (var s in sections.Where(s => s.Key != "plan_changes" && s.Key != "regression"))
        {
            Assert.Equal(status, s.Status);
            Assert.Equal(message, s.Message);
            Assert.False(s.ShowsGrid);
            Assert.Null(s.Table);
            Assert.Contains(status.Replace('_', ' '), s.Heading);
        }

        /* The parts that follow another part carry its status and message too, never a grid. */
        Assert.All(sections, s => Assert.False(s.ShowsGrid));
    }

    [Fact]
    public void APartWithNoMessage_SaysItsStatusInWords()
    {
        var sections = PgQueryDetailSections.Build(AllParts(PgQueryDetailStatus.Unavailable, null));

        Assert.All(sections.Where(s => s.Key != "plan_changes"), s => Assert.Equal(PgQueryDetailSections.DefaultMessage(PgQueryDetailStatus.Unavailable), s.Message));
        Assert.All(sections, s => Assert.False(string.IsNullOrWhiteSpace(s.Message)));
    }

    [Fact]
    public void AnOkPartWithRows_ShowsAGridAndNoMessage_AndOkWithNoRowsShowsNoGrid()
    {
        var withRow = AllParts(PgQueryDetailStatus.Ok, null) with
        {
            Databases = [Row(42, 1)],
            Findings = Part<IReadOnlyList<PgQueryDetailFinding>>(PgQueryDetailStatus.Ok, null, [new PgQueryDetailFinding(Start, 0.5, 0.9, "cat", "path", "story", "PG_BAD_ACTOR_42", null)]),
        };
        var sections = PgQueryDetailSections.Build(withRow);

        var findings = sections.Single(s => s.Key == "findings");
        Assert.True(findings.ShowsGrid);
        Assert.Null(findings.Message);
        Assert.Equal(["Analysed", "Severity", "Confidence", "Category", "Finding"], findings.Table!.Headers);
        Assert.Single(findings.Table.Rows);

        /* The status says ok and there is nothing to list: a message, not a header row over nothing. */
        var waits = sections.Single(s => s.Key == "waits");
        Assert.False(waits.ShowsGrid);
        Assert.False(string.IsNullOrWhiteSpace(waits.Message));
    }

    /// <summary>#12055: the Performance Insights waits are their own section beside the sampler's, a grid when events came back and the part's words when none did.</summary>
    [Fact]
    public void ThePerformanceInsightsWaitsPart_IsItsOwnSection_AGridWithEvents_AndTheStatusWordsWithout()
    {
        var withEvents = AllParts(PgQueryDetailStatus.Ok, null) with
        {
            InsightsWaits = Part<PgQueryDetailInsightsWaits?>(PgQueryDetailStatus.Ok, null,
                new PgQueryDetailInsightsWaits(400, [new DarlingPgWaitSamplingReader.PgWaitInsightsEvent("CPU", "CPU", 300), new DarlingPgWaitSamplingReader.PgWaitInsightsEvent("IO", "DataFileRead", 100)])),
        };
        var grid = PgQueryDetailSections.Build(withEvents).Single(s => s.Key == "insights_waits");
        Assert.True(grid.ShowsGrid);
        Assert.Equal(["Event type", "Event", "Session-seconds", "% of statement"], grid.Table!.Headers);
        Assert.Equal(2, grid.Table.Rows.Count);

        var gap = AllParts(PgQueryDetailStatus.Ok, null) with
        {
            InsightsWaits = Part<PgQueryDetailInsightsWaits?>(PgQueryDetailStatus.NotCollected, "No Performance Insights collector on this target.", null),
        };
        var words = PgQueryDetailSections.Build(gap).Single(s => s.Key == "insights_waits");
        Assert.False(words.ShowsGrid);
        Assert.Equal("No Performance Insights collector on this target.", words.Message);
    }

    [Fact]
    public void ANegative19DigitQueryId_StaysTextFromTheGridToTheHeader()
    {
        Assert.Equal(NegativeId, PgQueryDetailSections.KeyFor(NegativeId));
        Assert.Equal(NegativeId, PgQueryDetailSections.KeyFor(long.Parse(NegativeId, System.Globalization.CultureInfo.InvariantCulture)));
        Assert.True(PgQueryDetailSections.TryParseQueryId(NegativeId, out var id));
        Assert.Equal(-9223372036854775807L, id);

        var header = PgQueryDetailSections.Header(AllParts(PgQueryDetailStatus.Empty, "m", id));
        Assert.Equal("Query " + NegativeId, header);
        Assert.False(PgQueryDetailSections.TryParseQueryId("-9223372036854775809", out _));
    }

    [Fact]
    public void AnIdWithNoStatement_OpensNoWindow()
    {
        Assert.Null(PgQueryDetailSections.KeyFor("0"));
        Assert.Null(PgQueryDetailSections.KeyFor(0L));
        Assert.Null(PgQueryDetailSections.KeyFor((long?)null));
        Assert.Null(PgQueryDetailSections.KeyFor(""));
        Assert.Null(PgQueryDetailSections.KeyFor("not a number"));
    }

    [Fact]
    public void ATruncatedDatabaseList_SaysHowManyOfHowMany()
    {
        var rows = Enumerable.Range(1, 100).Select(i => Row(42, i)).ToList();
        var d = AllParts(PgQueryDetailStatus.Ok, null) with
        {
            Databases = rows,
            DatabasesTotal = 250,
            DatabasesTruncated = true,
            Totals = new PgQueryDetailTotals(2500, 125000, 5000, 1, 2, 3, 4, null),
        };

        var databases = PgQueryDetailSections.Build(d).Single(s => s.Key == "databases");

        Assert.True(databases.ShowsGrid);
        Assert.Equal(100, databases.Table!.Rows.Count);
        Assert.Contains("Showing 100 of 250 databases", databases.Note);
        Assert.Contains("showing 100 of 250 databases", PgQueryDetailSections.Summary(d));

        var whole = d with { Databases = rows.Take(3).ToList(), DatabasesTotal = 3, DatabasesTruncated = false };
        Assert.Null(PgQueryDetailSections.Build(whole).Single(s => s.Key == "databases").Note);
        Assert.Contains("3 databases", PgQueryDetailSections.DatabaseCount(whole));
    }

    [Fact]
    public void OnlyAChangeWithBothPlansStored_CanBeCompared()
    {
        var plans = new[] { "a", "b" }.Select(h => new PgDisplay.CapturedPlanRow { PlanHash = h, PlanJson = "[]" }).ToList();
        var pairs = PgQueryDetailSections.ComparablePlans(
            [new(DateTime.UnixEpoch, "a", "b"), new(DateTime.UnixEpoch, "b", "gone"), new(DateTime.UnixEpoch, null, "a")], plans);

        var (from, to) = Assert.Single(pairs);
        Assert.Equal(("a", "b"), (from.PlanHash, to.PlanHash));
    }
}
