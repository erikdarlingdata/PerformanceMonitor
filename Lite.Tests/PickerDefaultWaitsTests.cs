using System.Collections.Generic;
using System.Linq;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace Lite.Tests;

public sealed class PickerDefaultWaitsTests
{
    [Fact]
    public void TheDefaultWaits_NeverTickMoreThanThePickerDraws()
    {
        var available = new List<string> { "THREADPOOL", "WRITELOG" };
        available.AddRange(Enumerable.Range(0, 40).Select(i => $"PAGELATCH_{i:D2}"));

        var defaults = ServerTab.GetDefaultWaitTypes(available);

        Assert.Equal(30, defaults.Count);
        Assert.Contains("THREADPOOL", defaults);
        Assert.Contains("WRITELOG", defaults);
    }

    [Theory]
    [InlineData(1, "W0", null)]
    [InlineData(3, "W0, W1, W2", null)]
    [InlineData(30, "W0, W1, W2", "27 more")]
    public void TheNoLineNote_NamesThreeAndCountsTheRest(int items, string named, string? rest)
    {
        var note = PerformanceMonitor.Common.PickerLimits.NoLineNote("Lead", Enumerable.Range(0, items).Select(i => $"W{i}").ToList());

        Assert.Contains(named, note);
        Assert.DoesNotContain("W3", note);
        Assert.Equal(rest is not null, note.Contains(" more", System.StringComparison.Ordinal));
        if (rest is not null) Assert.Contains(rest, note);
    }
}
