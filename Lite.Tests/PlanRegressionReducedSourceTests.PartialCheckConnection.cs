using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #7217, #10263: the archive reset takes the write lock to delete and re-create the database, and the write lock waits only for readers
/// that hold the read lock, so a read that opens a store connection without the lock can hold it open across the reset. The check a call
/// makes over its partials before its first hold reads Parquet only, so it opens no store connection at all. The count is the store's own
/// tally of the connections it built: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static readonly TimeSpan CheckLockBudget = TimeSpan.FromMinutes(2);

    /// <summary>
    /// With the write lock held on another thread (the reset's), the check before the first hold finishes its work, makes the partials-only
    /// check, and builds no connection to the store.
    /// </summary>
    [Fact]
    public async Task TheCheckBeforeTheFirstHold_OpensNoStoreConnection_WhileTheWriteLockIsHeldOnAnotherThread()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var token = TestContext.Current.CancellationToken;
        var windows = BothWindows();
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", windows[0].Start, token);
        var stamp = new QueryStoreReducedSource.ClaimStamp();
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        var tally = QueryStoreReducedSource.TallyForTests();
        var connectionsBefore = store.MainConnectionsBuiltForTests;

        /* The write lock is process-wide, and the classes running alongside take it while they build their own databases: the writer here
           parks for its whole budget, so it holds the lock as soon as the current holder lets go (DuckDbInvestigationStoreTests, the #7217 theory). */
        store.WriteLockParkTail = CheckLockBudget;
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);
        var writer = Task.Factory.StartNew(() =>
        {
            using var writeLock = store.AcquireWriteLock(CheckLockBudget);
            held.SetResult();
            release.Wait(TimeSpan.FromMinutes(1));
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        try
        {
            await Task.WhenAny(held.Task, writer);
            if (writer.IsFaulted)
            {
                await writer;
            }

            await QueryStoreReducedSource.PrepareVerdictsAsync(stamp, store, plan, ServerId, windows, token);
        }
        finally
        {
            release.Set();
            await writer;
        }

        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(connectionsBefore, store.MainConnectionsBuiltForTests);
    }
}
