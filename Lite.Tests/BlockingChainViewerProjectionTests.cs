using System;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #6292: the Block Chain window prints each session's transaction start, which the pair rows hold on the monitored
/// server's own clock. The projection hands each stamp to the app's display conversion (the Server / Local / UTC mode the
/// grids honour) instead of letting the window print the stored clock whatever the mode.
/// </summary>
public class BlockingChainViewerProjectionTests
{
    private static BlockingPairRow Pair(int blocked, int blocking, DateTime blockedTran, DateTime blockingTran) => new()
    {
        EventTime = new DateTime(2026, 5, 22, 10, 0, 0),
        DatabaseName = "TestDb",
        BlockedSpid = blocked,
        BlockedTranStarted = blockedTran,
        BlockingSpid = blocking,
        BlockingTranStarted = blockingTran,
        WaitTimeMs = 1000,
        LockMode = "X",
        BlockingStatus = "running",
        MonitorLoop = 1,
    };

    [Fact]
    public void TransactionStarts_GoThroughTheDisplayConversion_ForEveryNodeOfTheTree()
    {
        var apexTran = new DateTime(2026, 5, 22, 2, 30, 0);
        var victimTran = new DateTime(2026, 5, 22, 2, 45, 0);
        var rows = new[] { Pair(58, 55, victimTran, apexTran) };
        var reconstruction = BlockingChainReconstructor.Reconstruct(rows, 50, 5000, 100_000, scopeByMonitorLoop: true);

        var stored = BlockingChainViewerProjection.BuildModelForSession(reconstruction, 1, 58, 0)!;
        Assert.Equal(apexTran, stored.Roots[0].TranStarted);

        /* A server seven hours behind UTC, shown in UTC mode: the window must say 09:30, not the stored 02:30. */
        var shown = BlockingChainViewerProjection.BuildModelForSession(reconstruction, 1, 58, 0, t => t.AddHours(7))!;
        Assert.Equal(apexTran.AddHours(7), shown.Roots[0].TranStarted);
        Assert.Equal(victimTran.AddHours(7), Assert.Single(shown.Roots[0].Children).TranStarted);
    }

    /// <summary>
    /// The clicked row's database picks its own chain when two databases of an Azure SQL Database server hold the same session ids
    /// at the same time (#13667). Rows without a scope (every other engine) ignore the database.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheClickedRowsDatabase_PicksItsOwnChain(bool perDatabase)
    {
        BlockingPairRow Row(string database, int blocked, int blocking) => new()
        {
            EventTime = new DateTime(2026, 5, 22, 10, 0, 0), DatabaseName = database, SessionScope = perDatabase ? database : string.Empty,
            BlockedSpid = blocked, BlockingSpid = blocking, WaitTimeMs = 1000, MonitorLoop = -1,
        };
        var rows = new[] { Row("SalesDb", 90, 82), Row("StockDb", 95, 90) };
        var reconstruction = BlockingChainReconstructor.Reconstruct(rows, 50, 5000, 100_000, scopeByMonitorLoop: true);

        BlockingChainModel Clicked(string database) => BlockingChainViewerProjection.BuildModelForSession(
            reconstruction, -1, 90, 0, scope: BlockingChainReconstructor.ScopeOf(rows, database))!;
        Assert.Equal(82, Clicked("SalesDb").Roots[0].Spid);
        Assert.Equal(perDatabase ? 90 : 82, Clicked("StockDb").Roots[0].Spid);
    }

    /// <summary>
    /// The empty-state text the Block Chain window shows when no chain holds the session reads with plain
    /// punctuation: a comma after the time range, not a dash. Both apps show the same text.
    /// </summary>
    [Fact]
    public void EmptyStateDetail_ReadsWithPlainPunctuation()
    {
        Assert.DoesNotContain("\u2014", BlockingChainViewerProjection.EmptyStateDetail, StringComparison.Ordinal);
        Assert.Contains("in this window, from either the", BlockingChainViewerProjection.EmptyStateDetail, StringComparison.Ordinal);
    }
}
