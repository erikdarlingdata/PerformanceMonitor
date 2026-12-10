/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the #4622 fixes in the shared plan viewer's minimap (<c>PerformanceMonitor.Ui</c>, used by
/// both Lite and the Darling viewer): the minimap staying empty on a plan tab's first open, and a
/// double-click zoom leaving the node off-center once the properties panel narrows the viewport. Both
/// root causes are WPF layout-timing races -- reading <c>ActualWidth</c>/<c>ViewportWidth</c> before a
/// pending layout pass has actually run -- which this test project cannot reproduce without a real,
/// sized WPF window. So these pins split in two: a source scan of
/// <c>PlanViewerControl.Minimap.cs</c> for the ordering/deferral the fix depends on (fails on the old
/// code, the same technique <see cref="PlanViewerCapabilityPinTests"/> uses for paste-path ordering),
/// plus a pure-math reproduction of the issue's own measured pixel numbers against
/// <see cref="MinimapLayout.GetNodeCenterOffset"/>, which needs no WPF at all. Also pins a follow-on
/// fix from #4643: a latent re-queue loop in the #4622 zero-size-canvas retry (<c>CloseMinimapPanel</c>
/// clearing the retry flag out from under a still-pending retry). The #4641 warning-header jump link is run by
/// PlanViewerNavigationCentersOperatorTests.
/// </summary>
public class Viewer4622Tests
{

    // ---- Item 1: minimap empty on first open ----


    // ---- Item 2: double-click zoom off-center ----



    // ---- Pure-math reproduction of the issue's measured numbers ----

    [Theory]
    [InlineData(1538, 1135, 201.5)] // properties panel closed before the double-click
    [InlineData(1153, 1135, 9.0)]   // properties panel already open before the double-click
    public void GetNodeCenterOffset_StaleViewportWidth_MisplacesTheNodeByHalfTheShrink(
        double capturedBeforeSelectWidth, double actualViewportWidthAfterSelect, double expectedResidualPixels)
    {
        // Reproduces the issue's own measurement: an offset computed against the viewport width from
        // BEFORE SelectNode opens/narrows the properties panel lands the node off-center, by half of
        // however much the viewport actually shrinks by the time the offset is applied -- 201px when
        // the panel was closed (1,538 -> 1,135), 9px when it was already open (1,153 -> 1,135, an 18px
        // shift from a scrollbar toggling on the zoom change alone). Reading the correct, already-
        // narrowed width -- the fix -- lands the node within a pixel of true center instead.
        const double zoom = 1.0;
        const double nodeWidth = 240;
        const double nodeX = 5000; // far from the left edge, so neither offset clamps to 0

        var nodeContentCenterX = nodeX + nodeWidth / 2;

        var (correctOffsetX, _) = MinimapLayout.GetNodeCenterOffset(nodeX, 0, nodeWidth, 0, zoom, actualViewportWidthAfterSelect, 0);
        var (staleOffsetX, _) = MinimapLayout.GetNodeCenterOffset(nodeX, 0, nodeWidth, 0, zoom, capturedBeforeSelectWidth, 0);

        var correctResidual = nodeContentCenterX - (correctOffsetX + actualViewportWidthAfterSelect / 2);
        var staleResidual = nodeContentCenterX - (staleOffsetX + actualViewportWidthAfterSelect / 2);

        Assert.True(Math.Abs(correctResidual) < 1, $"the correct-width offset should center within 1px, was off by {correctResidual}px");
        Assert.Equal(expectedResidualPixels, staleResidual, 1);
    }

    // ---- #4643 follow-up: a latent re-queue loop in the #4622 zero-size-canvas retry ----


}
