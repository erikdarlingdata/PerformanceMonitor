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
}
