using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>#4623: the empty Server Context card must not point at the repro script.</summary>
public class Viewer4623Tests
{
    [Fact]
    public void EmptyText_DescribesTheEmptyState_WithoutNamingTheReproScript()
    {
        Assert.Equal("Server context is shown for plans opened from a monitored server's data.", ServerContextCard.EmptyText);
        Assert.DoesNotContain("Repro", ServerContextCard.EmptyText);
    }
}
