using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a partial's sums stay exact past the BIGINT range, and the file classification cuts a window bound that carries sub-microsecond
/// ticks to the microsecond the statement compares at. The counts are the read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// Two claimed intervals of one plan, each with a product of average and executions that fits a BIGINT and a sum that does not: the
    /// partial keeps the exact sum (a DECIMAL(38,0)), so it builds, the statement reads it, and the rows are the full read's.
    /// </summary>
    [Fact]
    public async Task ASumOfProductsPastTheBigintRange_IsExactInThePartial_AndTheRowsAreTheFullReads()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedClaimEdges(rows, openIntervalTwins: ClaimDatabases, claimedIntervalTwins: []);
        rows.Add(Snapshot(90, 1, Old.AddMinutes(3), Old.AddMinutes(2), 1_000_000_000, 5_000_000_000));
        rows.Add(Snapshot(90, 2, Old.AddHours(1).AddMinutes(3), Old.AddHours(1).AddMinutes(2), 1_000_000_000, 5_000_000_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        Assert.True(File.Exists(ThePartialOf(store)), "the partial of the file was not built");
        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
    }

    private static QueryStoreReducedSource.DerivedBounds BoundsOf(DateTime minFirst, DateTime maxCollected, DateTime minLet, DateTime maxLet) =>
        new(minFirst, maxCollected, minLet, false, maxLet, false);

    /// <summary>
    /// A window start with 100 ns ticks (5 ticks past the microsecond) is cut to the microsecond the statement compares at: a file whose
    /// earliest last execution is that microsecond passes the statement's filter, so the file is wholly inside, not cut.
    /// </summary>
    [Fact]
    public void AFileWhoseEarliestLastExecutionIsTheWindowStartCutToTheMicrosecond_IsWhollyInside()
    {
        var micro = new DateTime(2026, 10, 1, 10, 0, 0, DateTimeKind.Utc);
        var window = new QueryStoreReducedSource.Window(micro.AddTicks(5), micro.AddHours(2).AddTicks(5));
        var bounds = BoundsOf(micro, micro.AddHours(1), micro, micro.AddMinutes(30));

        Assert.True(bounds.AllIn(window));
        Assert.False(bounds.AllOut(window));
    }

    /// <summary>
    /// A file whose newest last execution is the microsecond the window start is cut to passes the statement's filter, so the file is not
    /// wholly outside: a start with 5 ticks past the microsecond must not put it outside.
    /// </summary>
    [Fact]
    public void AFileWhoseNewestLastExecutionIsTheWindowStartCutToTheMicrosecond_IsNotWhollyOutside()
    {
        var micro = new DateTime(2026, 10, 1, 10, 0, 0, DateTimeKind.Utc);
        var window = new QueryStoreReducedSource.Window(micro.AddTicks(5), micro.AddHours(2).AddTicks(5));
        var bounds = BoundsOf(micro.AddHours(-3), micro.AddHours(-1), micro.AddHours(-3), micro);

        Assert.False(bounds.AllOut(window));
        Assert.False(bounds.AllIn(window));
    }
}
