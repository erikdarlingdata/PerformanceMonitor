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
///
/// <para>Collection <c>process-write-lock</c>: the write lock is process-wide and the test parks a writer on it for as long as the
/// current holders keep it, so the collection runs alone, after the parallel classes, and no class of the process holds a lock the writer
/// waits for or waits for the writer.</para>
/// </summary>
[Collection(ProcessWriteLockCollection.Name)]
public sealed class PlanRegressionReducedSourceWriteLockTests : IDisposable
{
    private static readonly TimeSpan CheckLockBudget = TimeSpan.FromMinutes(2);

    private readonly PlanRegressionReducedSourceTests _seeds = new();

    public void Dispose() => _seeds.Dispose();

    /// <summary>
    /// With the write lock held on another thread (the reset's), the check before the first hold finishes its work, makes the partials-only
    /// check, and builds no connection to the store.
    /// </summary>
    [Fact]
    public async Task TheCheckBeforeTheFirstHold_OpensNoStoreConnection_WhileTheWriteLockIsHeldOnAnotherThread()
    {
        var store = await _seeds.ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var token = TestContext.Current.CancellationToken;
        var windows = PlanRegressionReducedSourceTests.BothWindows();
        var plan = await store.PlanArchiveReadAsync(PlanRegressionReducedSourceTests.Table, "last_execution_time", windows[0].Start, token);
        var stamp = new QueryStoreReducedSource.ClaimStamp();
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        var tally = QueryStoreReducedSource.TallyForTests();
        var connectionsBefore = store.MainConnectionsBuiltForTests;

        /* The writer parks for its whole budget, so it holds the lock as soon as the current holder lets go. */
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

            await QueryStoreReducedSource.PrepareVerdictsAsync(stamp, store, plan, PlanRegressionReducedSourceTests.ServerId, windows, token);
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

/// <summary>The collection of the tests that take the process-wide store write lock and hold it while the code under test runs: it runs alone, after the parallel classes.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ProcessWriteLockCollection
{
    public const string Name = "process-write-lock";
}
