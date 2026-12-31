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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Viewer;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the PerfCast tab shows the saved projection guardrail the way <c>get_headroom_projection</c>'s reply does, rendered on an STA
/// thread from a seeded read. Tripped, the answer is low confidence with the guardrail's sentence, never quiet, and the chart draws the 95%
/// band only. Clear, the answer is today's.
/// </summary>
public sealed class PerfCastTabGuardrailRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>The guardrail's own result when every hour it reads missed, as the shared read gives it.</summary>
    private static readonly PerfCastGuardrailResult Tripped = PerfCastGuardrail.Evaluate([true, true, true, true, true, true], 2);

    private static readonly PerfCastGuardrailResult Clear = PerfCastGuardrail.Evaluate([false, false, false, false, false, false], 2);

    private static CpuProjection Seed(PerfCastHeadroomState state, string? quiet = null, int hours = 48, bool bandMeasured = true)
    {
        var projected = Enumerable.Range(0, hours)
            .Select(i =>
            {
                double p95 = 20 + (i % 24) / 4d;
                return new CpuProjectionHour(AsOf.AddHours(i), p95, p95 - 10, p95 - 5, p95 + 5, p95 - 10, p95 + 10);
            })
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            20,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(state, "queries", null, 1, null, "Headroom sentence for " + state + "."),
            new[] { new PerfCastAssumption("weekly_shape", "The workload keeps its weekly shape over the lookahead.") },
            false,
            quiet);
        return new CpuProjection(null, 8, 4, 1, 30, projected, Array.Empty<CpuCountChange>(), null, null, null, summary, bandMeasured);
    }

    private static ViewerPerfCastRead Read(CpuProjection projection, PerfCastGuardrailResult guardrail) =>
        new(ViewerPerfCastRead.Data, null, projection, Guardrail: guardrail);

    private static List<ScottPlot.Plottables.FillY> Bands(PerfCastTab tab) =>
        ((WpfPlot)tab.FindName("ProjectionChart")).Plot.GetPlottables().OfType<ScottPlot.Plottables.FillY>().ToList();

    private static T Named<T>(PerfCastTab tab, string name) => (T)tab.FindName(name);

    [Fact]
    public void ATrippedGuardrail_IsLowConfidenceWithItsSentence_AndDrawsThe95PercentBandOnly_EvenAfterARedraw()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached), Tripped));

            var line = Named<TextBlock>(tab, "LowConfidenceLine");
            Assert.Equal(Visibility.Visible, line.Visibility);
            Assert.Contains(Tripped.Sentence + " Its CPU band is the 95% band.", line.Text, StringComparison.Ordinal);
            var band = Assert.Single(Bands(tab));
            Assert.Equal("95% band", band.LegendText);

            /* A theme change draws the last result again, still with the 95% band only. */
            tab.RedrawChart();
            Assert.Equal("95% band", Assert.Single(Bands(tab)).LegendText);
        });
    }

    [Fact]
    public void ATrippedGuardrail_NeverShowsTheQuietSentence()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            const string quiet = "CPU stays far under the limit at every growth offered.";

            /* A shape no live read produces: the engine never answers quiet with AllowQuiet false, which a tripped guardrail sets. This
               covers the tab's own guard in ShownSentence. PerfCastGuardrailParityLiveTests covers the live path. */
            tab.Show(Read(Seed(PerfCastHeadroomState.Quiet, quiet: quiet, hours: 0), Tripped));

            var state = Named<TextBlock>(tab, "StateLine").Text;
            Assert.DoesNotContain(quiet, state, StringComparison.Ordinal);
            Assert.Equal("Projection: Headroom sentence for Quiet.", state);
            Assert.Equal(Visibility.Visible, Named<TextBlock>(tab, "LowConfidenceLine").Visibility);
        });
    }

    [Fact]
    public void ATrippedGuardrail_OnAProjectionWithNoMeasuredBand_NeverClaimsA95PercentBand()
    {
        StaTestThread.Run(() =>
        {
            /* #10653: thin history measures no band, so the tripped guardrail's line gives the trip reason and says no band is shown. */
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached, bandMeasured: false), Tripped));

            var line = Named<TextBlock>(tab, "LowConfidenceLine");
            Assert.Equal(Visibility.Visible, line.Visibility);
            Assert.Contains(Tripped.Sentence, line.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("95%", line.Text, StringComparison.Ordinal);
            Assert.Contains("no CPU band", line.Text, StringComparison.Ordinal);
            Assert.Empty(Bands(tab));
        });
    }

    [Fact]
    public void AClearGuardrail_KeepsTodaysAnswer_BothBands_NoLowConfidence_AndTheQuietSentence()
    {
        StaTestThread.Run(() =>
        {
            var tab = new PerfCastTab();
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached), Clear));

            Assert.Equal(Visibility.Collapsed, Named<TextBlock>(tab, "LowConfidenceLine").Visibility);
            var bands = Bands(tab);
            Assert.Equal(2, bands.Count);
            Assert.Contains(bands, b => b.LegendText == "95% band");
            Assert.Contains(bands, b => b.LegendText == "80% band");

            /* A tripped read, then a clear one: the second draw has both bands again. */
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached), Tripped));
            Assert.Single(Bands(tab));
            tab.Show(Read(Seed(PerfCastHeadroomState.NotReached), Clear));
            Assert.Equal(2, Bands(tab).Count);

            const string quiet = "CPU stays far under the limit at every growth offered.";
            tab.Show(Read(Seed(PerfCastHeadroomState.Quiet, quiet: quiet, hours: 0), Clear));
            Assert.Equal("Projection: " + quiet, Named<TextBlock>(tab, "StateLine").Text);
            Assert.Equal(Visibility.Collapsed, Named<TextBlock>(tab, "LowConfidenceLine").Visibility);
        });
    }
}
