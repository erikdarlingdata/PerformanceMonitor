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
    public void AHeldLoneFact_UnderANullRouteColumn_SaysItAssumedTheDigestRoute()
    {
        /* A notify-worthy lone fact at the confidence floor, under the store's default knobs (floor 1.5, the route column NULL). NULL
           means darling.json's knob governs, which the Viewer cannot read: it judges by the shipped digest default, and the line says
           that, since a deployment that sets "page" there paged this finding. */
        var row = Row(severity: 1.8, factCount: 1, confidence: StoryConfidence.Floor);
        var settings = new AlertSettingsRow { AnalysisNotifySeverity = 1.5, AnalysisUncorroboratedRoute = null };
        var expected = new FindingRoutingLens(1.5, FindingRoute.Digest).NotPagedReason(row.Finding);
        Assert.False(string.IsNullOrEmpty(expected));

        var card = CardFor(row, settings);

        Assert.True(card.ShowNotPaged);
        Assert.Equal("Not paged (assuming the default digest route): " + expected, card.NotPagedText);
        Assert.Equal(expected, card.Item.NotPagedReason);
    }

    [Fact]
    public void AHeldLoneFact_UnderASetDigestRoute_KeepsThePlainWording()
    {
        /* The store column holds the route, so the Viewer read the knob the gate applied and the line states the hold plainly. */
        var row = Row(severity: 1.8, factCount: 1, confidence: StoryConfidence.Floor);
        var settings = new AlertSettingsRow { AnalysisNotifySeverity = 1.5, AnalysisUncorroboratedRoute = "digest" };
        var expected = new FindingRoutingLens(1.5, FindingRoute.Digest).NotPagedReason(row.Finding);
        Assert.False(string.IsNullOrEmpty(expected));

        var card = CardFor(row, settings);

        Assert.True(card.ShowNotPaged);
        Assert.Equal("Not paged: " + expected, card.NotPagedText);
    }

    [Fact]
    public void AnOutOfRangeStoredFloor_IsClampedAsTheServiceClampsIt()
    {
        /* A stored floor of 5 reads as 2.0: a 2.0 lone fact at the confidence floor is a paging candidate the gate held. Unclamped,
           2.0 is under 5 and the line would vanish. */
        var high = Row(severity: 2.0, factCount: 1, confidence: StoryConfidence.Floor);
        var highCard = CardFor(high, new AlertSettingsRow { AnalysisNotifySeverity = 5.0, AnalysisUncorroboratedRoute = "digest" });
        var highExpected = new FindingRoutingLens(2.0, FindingRoute.Digest).NotPagedReason(high.Finding);
        Assert.False(string.IsNullOrEmpty(highExpected));
        Assert.Equal("Not paged: " + highExpected, highCard.NotPagedText);

        /* A stored floor of -1 reads as 0.0: a 0.1 lone fact with a matched co-fire check is one fact at the bar (under 0.0 + 0.25),
           held, and the reason names the 0.00 bar. Unclamped, 0.1 clears -1 + 0.25, the finding pages and the line would vanish. */
        var low = Row(severity: 0.1, factCount: 1, confidence: 0.5);
        var lowCard = CardFor(low, new AlertSettingsRow { AnalysisNotifySeverity = -1.0, AnalysisUncorroboratedRoute = "digest" });
        var lowExpected = new FindingRoutingLens(0.0, FindingRoute.Digest).NotPagedReason(low.Finding);
        Assert.False(string.IsNullOrEmpty(lowExpected));
        Assert.Equal("Not paged: " + lowExpected, lowCard.NotPagedText);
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
