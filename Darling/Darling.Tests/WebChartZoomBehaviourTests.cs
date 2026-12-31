/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Dragging across a server-tab or FinOps line chart narrows its x-axis to the brushed span over the points it already
/// loaded, a reset chip puts the full axis back, and the zoom survives the 60 s poll's rebuild. These run the shipped
/// <c>charts.js</c> under Node (<c>web-chart-zoom-harness.mjs</c>): a 101-point series, a pointer drag across the plot,
/// then a rebuild under the same and under a different key. Node is skipped when it is not installed; the source pins
/// at the end hold without it.
/// </summary>
public sealed class WebChartZoomBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-chart-zoom-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped chart script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the chart zoom harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the chart zoom harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Labels(JsonElement shown) =>
        shown.GetProperty("labels").EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void ABrush_NarrowsTheDomainToTheBrushedSpan_OverTheLoadedPoints()
    {
        var r = Run();
        Assert.False(r.GetProperty("before").GetProperty("chip").GetBoolean());
        // The drag ran from minute 20 to minute 40; the held span is that, to within a pixel of the 8 px floor.
        Assert.InRange(r.GetProperty("zoom").GetProperty("from").GetDouble(), 19.9, 20.1);
        Assert.InRange(r.GetProperty("zoom").GetProperty("to").GetDouble(), 39.9, 40.1);
        // 21 points inside the span plus one neighbour each side, so the line reaches both axis edges.
        Assert.Equal(23, r.GetProperty("appliedPoints").GetInt32());
        Assert.InRange(r.GetProperty("appliedWindow")[0].GetDouble(), 19.9, 20.1);
        Assert.InRange(r.GetProperty("appliedWindow")[1].GetDouble(), 39.9, 40.1);
        var zoomed = r.GetProperty("zoomed");
        Assert.True(zoomed.GetProperty("chip").GetBoolean());
        Assert.NotEqual(Labels(r.GetProperty("before")), Labels(zoomed));
    }

    /// <summary>The same brush on a chart drawn at a measured width (1,600 px, off the 1,000 px default, #5586) holds the
    /// same minutes.</summary>
    [Fact]
    public void ABrushOnAChartDrawnAtAMeasuredWidth_HoldsTheSameSpan()
    {
        var z = Run().GetProperty("measuredZoom");
        Assert.InRange(z.GetProperty("from").GetDouble(), 19.9, 20.1);
        Assert.InRange(z.GetProperty("to").GetDouble(), 39.9, 40.1);
    }

    [Fact]
    public void Reset_RestoresTheFullDomain_AndClearsTheHeldZoom()
    {
        var r = Run();
        Assert.True(r.GetProperty("preReset").GetProperty("chip").GetBoolean());
        var post = r.GetProperty("postReset");
        Assert.False(post.GetProperty("chip").GetBoolean());
        Assert.Equal(Labels(r.GetProperty("before")), Labels(post));
        Assert.False(r.GetProperty("postResetHeld").GetBoolean());
    }

    [Fact]
    public void TheZoom_IsReappliedAfterARebuild_UnderTheSameKey_AndNotUnderAnother()
    {
        var r = Run();
        var rebuilt = r.GetProperty("rebuilt");
        Assert.True(rebuilt.GetProperty("chip").GetBoolean());
        Assert.Equal(Labels(r.GetProperty("zoomed")), Labels(rebuilt));

        foreach (var other in new[] { "otherServer", "otherChart", "otherRange" })
        {
            var shown = r.GetProperty(other);
            Assert.False(shown.GetProperty("chip").GetBoolean(), other + " drew a zoom that belongs to another key");
            Assert.Equal(Labels(r.GetProperty("before")), Labels(shown));
        }
    }

    [Fact]
    public void AShortDrag_IsAClick_AndHoldsNoZoom()
    {
        Assert.False(Run().GetProperty("clickHeld").GetBoolean());
    }

    [Fact]
    public void AnEmptySpanBrush_StoresNothing_AndALaterPointInTheSpanDoesNotZoom()
    {
        var r = Run();
        Assert.False(r.GetProperty("emptyHeld").GetBoolean());
        Assert.False(r.GetProperty("emptyChip").GetBoolean());
        Assert.False(r.GetProperty("emptyLater").GetProperty("chip").GetBoolean());
        Assert.Equal(Labels(r.GetProperty("emptyLaterBaseline")), Labels(r.GetProperty("emptyLater")));
    }

    [Fact]
    public void AHeldZoom_ThatNoLongerHoldsAPoint_IsDroppedAtDraw()
    {
        var r = Run();
        Assert.False(r.GetProperty("agedOutHeld").GetBoolean());
        Assert.False(r.GetProperty("agedOutChip").GetBoolean());
    }

    [Fact]
    public void TheZoomedLine_KeepsOneNeighbourEachSide_AndThePlotClipsAtTheEdge()
    {
        var r = Run();
        var minutes = r.GetProperty("edgeMinutes").EnumerateArray().Select(e => e.GetDouble()).ToArray();
        Assert.Equal(20d, minutes.First());
        Assert.Equal(41d, minutes.Last());
        Assert.Equal(22, minutes.Length);
        Assert.True(r.GetProperty("lineClipped").GetBoolean());
        var clip = r.GetProperty("clipRect");
        var xs = r.GetProperty("lineXs").EnumerateArray().Select(e => e.GetDouble()).ToArray();
        Assert.True(xs.First() < clip.GetProperty("x").GetDouble());
        Assert.True(xs.Last() > clip.GetProperty("x").GetDouble() + clip.GetProperty("w").GetDouble());
    }

    [Fact]
    public void TheScope_IgnoresTheHashQuery()
    {
        Assert.True(Run().GetProperty("scopeQueryStripped").GetBoolean());
    }



}
