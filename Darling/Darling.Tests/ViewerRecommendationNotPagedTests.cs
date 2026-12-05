/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10486: the Viewer's Recommendations card says why a finding did not page, as Lite's card does (#3712). The lens comes from the
/// store's alert settings row the Viewer already reads, and the card carries the gate's reason as a muted "Not paged" line.
/// </summary>
public sealed class ViewerRecommendationNotPagedTests
{
    private static ViewerFindingRow Row(double severity, int factCount, double confidence, string rootFactKey = "ANOMALY_CPU_SPIKE")
    {
        var finding = new AnalysisFinding
        {
            FindingId = 1,
            AnalysisTime = new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc),
            ServerId = 1,
            ServerName = "SQL2022",
            Severity = severity,
            Confidence = confidence,
            Category = "cpu",
            StoryPath = "a -> b",
            StoryPathHash = "hash-" + rootFactKey + severity + factCount,
            RootFactKey = rootFactKey,
            FactCount = factCount,
        };
        return new ViewerFindingRow
        {
            SeverityBand = ViewerDataService.SeverityBand(severity),
            RawSeverity = severity,
            Title = ViewerDataService.FindingTitle(finding),
            Category = finding.Category,
            DatabaseName = "",
            Finding = finding,
        };
    }

    private static RecommendationCardViewModel OnlyCard(RecommendationsViewModel vm) =>
        Assert.Single(Assert.Single(vm.Sections).Cards);

    private static RecommendationCardViewModel CardFor(ViewerFindingRow row, AlertSettingsRow? settings) =>
        OnlyCard(RecommendationsViewModel.FromFindings(
            new[] { row }, "SQL2022", routingLens: RecommendationsViewModel.RoutingLensFor(settings)));

    [Fact]
    public void AHeldLoneFact_ShowsNotPagedWithTheGatesReason()
    {
        /* A notify-worthy lone fact at the confidence floor, under the store's default knobs (floor 1.5, the route column NULL so the
           shipped digest default governs): the gate held it, so the card says so with the gate's own sentence. */
        var row = Row(severity: 1.8, factCount: 1, confidence: StoryConfidence.Floor);
        var settings = new AlertSettingsRow { AnalysisNotifySeverity = 1.5, AnalysisUncorroboratedRoute = null };
        var expected = new FindingRoutingLens(1.5, FindingRoute.Digest).NotPagedReason(row.Finding);
        Assert.False(string.IsNullOrEmpty(expected));

        var card = CardFor(row, settings);

        Assert.True(card.ShowNotPaged);
        Assert.Equal("Not paged: " + expected, card.NotPagedText);
        Assert.Equal(expected, card.Item.NotPagedReason);
    }

    [Fact]
    public void APagedChain_ABelowFloorFinding_ThePageRoute_AndNoSettingsRow_HideTheLine()
    {
        var settings = new AlertSettingsRow { AnalysisNotifySeverity = 1.5, AnalysisUncorroboratedRoute = null };

        /* Two facts in the chain: corroborated, so it paged. */
        var chain = CardFor(Row(severity: 1.8, factCount: 2, confidence: 0.6), settings);
        /* Below the notify floor: never a paging candidate, nothing to say. */
        var belowFloor = CardFor(Row(severity: 1.2, factCount: 1, confidence: StoryConfidence.Floor), settings);
        /* The store routes uncorroborated findings to a page: the lone fact paged. */
        var pageRoute = CardFor(
            Row(severity: 1.8, factCount: 1, confidence: StoryConfidence.Floor),
            new AlertSettingsRow { AnalysisNotifySeverity = 1.5, AnalysisUncorroboratedRoute = "page" });
        /* No settings row read yet: no lens, so no card claims a routing decision. */
        var noRow = CardFor(Row(severity: 1.8, factCount: 1, confidence: StoryConfidence.Floor), null);

        foreach (var card in new[] { chain, belowFloor, pageRoute, noRow })
        {
            Assert.False(card.ShowNotPaged);
            Assert.Equal(string.Empty, card.NotPagedText);
        }
    }

    [Fact]
    public void TheNotifyFloorComesFromTheSettingsRow()
    {
        /* A 1.2 lone fact is below the shipped 1.5 floor, but a store floor of 1.0 makes it a paging candidate the gate held. */
        var row = Row(severity: 1.2, factCount: 1, confidence: StoryConfidence.Floor);

        var lowered = CardFor(row, new AlertSettingsRow { AnalysisNotifySeverity = 1.0, AnalysisUncorroboratedRoute = "digest" });

        Assert.True(lowered.ShowNotPaged);
        Assert.StartsWith("Not paged: ", lowered.NotPagedText, StringComparison.Ordinal);
    }
}
