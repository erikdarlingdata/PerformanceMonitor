/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using PerformanceMonitor.Ui;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #1891: the Add Server dialogs used to clamp against <c>SystemParameters.WorkArea</c>, which always reports
/// the PRIMARY monitor. On a secondary monitor shorter than the primary that reproduces the very
/// off-screen-footer bug #1828/#1829 fixed.
///
/// <para>Two halves are pinned here, because the fix has two failure modes. The arithmetic — where the top
/// edge belongs given a work area — is unit-tested directly. The wiring — that both dialogs actually ASK for
/// their own monitor rather than the primary — is source-parsed, since a WPF <c>Window</c> needs an STA thread
/// and an <c>Application</c> to instantiate, and the regression that matters is one app being fixed while its
/// twin is not.</para>
/// </summary>
public sealed class WindowWorkAreaTests
{
    /// <summary>A 1080p work area with a 40px taskbar, at the origin: the primary-monitor shape.</summary>
    private static readonly Rect Primary = new(0, 0, 1920, 1040);

    /// <summary>
    /// A SHORTER monitor to the right of the primary — the configuration that made this a bug. Its bottom is
    /// 808, well above the primary's 1040, so anything clamped against the primary overshoots it.
    /// </summary>
    private static readonly Rect ShorterSecondary = new(1920, 0, 1280, 768);

    [Fact]
    public void ClampTop_LeavesAWindowThatFits_ExactlyWhereItIs()
    {
        /* The common case, and the one a multi-monitor change is most likely to break: a dialog that fits
           must not be nudged by a single pixel. */
        Assert.Equal(100, WindowWorkArea.ClampTop(top: 100, actualHeight: 400, Primary));
        Assert.Equal(0, WindowWorkArea.ClampTop(top: 0, actualHeight: 1040, Primary));
    }

    [Fact]
    public void ClampTop_PullsUpAWindowWhoseBottomHasGrownPastTheWorkArea()
    {
        /* #1828's case: SizeToContent growth is top-anchored, so the footer walks off the bottom. */
        Assert.Equal(640, WindowWorkArea.ClampTop(top: 900, actualHeight: 400, Primary));
    }

    [Fact]
    public void ClampTop_OnAShorterSecondaryMonitor_UsesThatMonitorsBottom_NotThePrimarys()
    {
        /* The #1891 case stated as arithmetic. A dialog 400 tall at top 600 fits the primary (1000 <= 1040)
           and is left alone there - which is exactly why clamping the secondary against the primary's numbers
           did nothing while the footer sat 232px below the secondary's visible area. */
        Assert.Equal(600, WindowWorkArea.ClampTop(top: 600, actualHeight: 400, Primary));
        Assert.Equal(368, WindowWorkArea.ClampTop(top: 600, actualHeight: 400, ShorterSecondary));
    }

    [Fact]
    public void ClampTop_NeverPushesTheTitleBarAboveTheWorkArea()
    {
        /* A dialog taller than the screen has to lose its BOTTOM, not its title bar: dragging it back is the
           only recovery, and that needs the title bar reachable. */
        Assert.Equal(ShorterSecondary.Top, WindowWorkArea.ClampTop(top: 100, actualHeight: 2000, ShorterSecondary));
    }

    [Fact]
    public void ClampTop_PullsDownAWindowThatStartedAboveTheWorkArea_ThenFitsOnceCapped()
    {
        /* #9093: Settings declares 750 tall, CenterOwner places it by that on a 720 work area (top -15), then
           Clamp caps the height to 720. The bottom now fits, but the title bar is still above the screen. */
        Assert.Equal(0, WindowWorkArea.ClampTop(top: -15, actualHeight: 720, new Rect(0, 0, 1024, 720)));
    }

    [Fact]
    public void ClampTop_OnAWorkAreaAboveThePrimary_LeavesAWindowInsideItAlone_AndPullsOneAboveItDown()
    {
        /* A second monitor stacked above the primary: Top is -1080, so a plain 0 floor would be wrong. */
        var above = new Rect(0, -1080, 1920, 1040);
        Assert.Equal(-900, WindowWorkArea.ClampTop(top: -900, actualHeight: 400, above));
        Assert.Equal(above.Top, WindowWorkArea.ClampTop(top: -1095, actualHeight: 400, above));
    }

    [Fact]
    public void ClampTop_RespectsAWorkAreaThatDoesNotStartAtTheOrigin()
    {
        /* A monitor above-left of the primary has NEGATIVE coordinates, and a taskbar on top pushes the work
           area's Top down. Both are ordinary and both break a clamp that assumes 0. */
        var aboveLeft = new Rect(-1600, -900, 1600, 860);
        Assert.Equal(-100, WindowWorkArea.ClampTop(top: 200, actualHeight: 60, aboveLeft));
        Assert.Equal(aboveLeft.Top, WindowWorkArea.ClampTop(top: 0, actualHeight: 5000, aboveLeft));
    }




}
