using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

public class ViewerChartCardZeroMarkTests
{
    /// <summary>A chart with no rows draws only a baseline, which plots no point, so it is not "0 throughout".</summary>
    [Fact]
    public void AChartWithNoPoints_IsNotZeroThroughout()
    {
        using var plot = new ScottPlot.Plot();
        var line = ChartAxisStart.Baseline(plot.Add.Scatter(new[] { 1.0, 2.0 }, new[] { 0.0, 0.0 }));
        line.LegendText = "Current Waits";
        Assert.False(ViewerChartCards.IsZeroThroughout(plot));

        plot.Add.Scatter(new[] { 1.0, 2.0 }, new[] { 0.0, 0.0 }).LegendText = "PAGEIOLATCH_SH";
        Assert.True(ViewerChartCards.IsZeroThroughout(plot));
    }
}
