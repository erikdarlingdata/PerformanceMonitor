using System;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: <c>MayStraddle</c> compares the window start the way the statement does, cut to the microsecond.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// <c>MayStraddle</c> for a file whose other bounds can straddle, so the newest <c>last_execution_time</c> against the window start
    /// decides (100 ns ticks, ten to the microsecond). The start is cut to the microsecond: a file whose newest time equals the cut start
    /// holds rows the statement's <c>max_let &lt; S</c> test passes, whatever sub-microsecond ticks the start carries.
    /// </summary>
    [Theory]
    [InlineData("max_let a microsecond before the start", -10L, 0L, false, false)]
    [InlineData("max_let at the start", 0L, 0L, false, true)]
    [InlineData("max_let at a start one tick past it", 0L, 1L, false, true)]
    [InlineData("max_let at a start nine ticks past it", 0L, 9L, false, true)]
    [InlineData("max_let a microsecond before a start one tick past it", -10L, 1L, false, false)]
    [InlineData("max_let at a start a microsecond past it", 0L, 10L, false, false)]
    [InlineData("a NULL max_let in the file, the newest before the start", -10L, 0L, true, true)]
    public void ADerivedFilesBounds_SayWhetherAKeyCanStraddleAWindowStart_ToTheMicrosecond(
        string shape, long maxLet, long startTicks, bool anyNullMaxLet, bool mayStraddle)
    {
        var start = Now.AddDays(-14);
        var end = Now.AddHours(-1);
        var bounds = new QueryStoreReducedSource.DerivedBounds(
            start.AddHours(-1), end.AddHours(1), start.AddHours(1), false, start.AddTicks(maxLet), anyNullMaxLet);

        Assert.True(
            mayStraddle == bounds.MayStraddle(new QueryStoreReducedSource.Window(start.AddTicks(startTicks), end)),
            $"MayStraddle should be {mayStraddle} for: {shape}");
    }
}
