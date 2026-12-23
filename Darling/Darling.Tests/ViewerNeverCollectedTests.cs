using System;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Visibility = System.Windows.Visibility;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12900: the Viewer gives no all-clear for a server nothing was collected from, or for a skipped system_health read.</summary>
public sealed class ViewerNeverCollectedTests
{
    private static Task<(string Text, Visibility Visibility)> Read(
        ViewerServerTab.CollectorLastRunReader lastRun, string? status = null) =>
        ViewerServerTab.ReadEngineGapStateAsync(
            lastRun, null, 7, "sql-01", 3, MonitoredEngineKind.SqlServer, "system_health_events", 0,
            (_, _) => Task.FromResult<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)>((status, "no session", DateTime.UtcNow)),
            AwsRdsKind.None);

    [Fact]
    public async Task ANeverCollectedServer_SaysSo_AndAFailedReadSaysNothing()
    {
        var never = await Read((_, _) => Task.FromResult<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)>((null, null, null)));
        Assert.Equal(("Nothing has been collected from sql-01 yet.", Visibility.Visible), never);

        var failed = await Read((_, _) => throw new InvalidOperationException("store down"));
        Assert.Equal(Visibility.Collapsed, failed.Visibility);
    }

    [Fact]
    public async Task ASkippedSystemHealthRun_GivesItsSentence_OnTheSevereErrorsPanel()
    {
        var ran = DateTime.UtcNow.AddMinutes(-5);
        var (text, visibility) = await Read(
            (_, _) => Task.FromResult<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)>((ran, ran, ran)),
            "SESSION_MISSING");
        Assert.Equal(Visibility.Visible, visibility);
        Assert.Contains("no session", text, StringComparison.Ordinal);

        var source = File.ReadAllText(Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Viewer", "ViewerServerTab.SystemEvents.cs"));
        Assert.Contains("await ShowEngineGapAsync(SevereErrorsNoDataMessage, \"system_health_events\", data.Count, keepsOwnEmptyText: true);", source, StringComparison.Ordinal);
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "") =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", ".."));
}
