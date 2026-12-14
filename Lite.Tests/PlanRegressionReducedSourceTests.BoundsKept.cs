/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11245: the bounds of a derived file are read once per file, length and write time, and the first read after a start or after a build used
/// to pay for them (0.6 s over 39 files). A build keeps the bounds of the file it writes, and the startup pass keeps those of every other file,
/// so the first read of either kind runs no bounds aggregate.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static readonly QueryStoreReducedSource.Kind[] BothKinds = [QueryStoreReducedSource.Kind.PlanRegressionCost, QueryStoreReducedSource.Kind.Regressions];

    /// <summary>Two archive files and their derived files, built by the pass under test.</summary>
    private async Task<(DuckDbInitializer Store, string[] DerivedFiles)> StoreWithDerivedFilesAsync()
    {
        var store = await NewStoreAsync();
        var rows = Query(1);
        rows.AddRange(Query(2, "Db2"));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Old.AddMinutes(30), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        var files = Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet");
        Assert.Equal(2, files.Length);
        return (store, files);
    }

    /// <summary>The bounds aggregates one read of <paramref name="kind"/> runs over the store's derived files.</summary>
    private static async Task<int> BoundsReadsOfAsync(DuckDbInitializer store, QueryStoreReducedSource.Kind kind)
    {
        var token = TestContext.Current.CancellationToken;
        var start = Now.AddDays(-30);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", start, token);
        var tally = QueryStoreReducedSource.TallyForTests();
        using var readLock = store.AcquireReadLock(token);
        using var connection = store.CreateConnection();
        await connection.OpenAsync(token);
        await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId, [new QueryStoreReducedSource.Window(start, Now)],
            _ => Task.FromResult(0), token, kind);
        Assert.True(tally.Builds > 0);
        return tally.BoundsReads;
    }

    /// <summary>A write time the process has never seen for the file, as a file built by an earlier process has.</summary>
    private static void ForgetKept(IEnumerable<string> files)
    {
        foreach (var file in files) File.SetLastWriteTimeUtc(file, File.GetLastWriteTimeUtc(file).AddSeconds(2));
    }

    /// <summary>
    /// A build keeps the bounds of the file it writes: the first read of the cost kind and of the regressions kind runs no bounds aggregate,
    /// and the kept values are the ones a read of the same file gives (the file is copied to a name with no kept bounds and read).
    /// </summary>
    [Fact]
    public async Task ABuild_KeepsTheBoundsOfTheFileItWrites_ForBothKinds()
    {
        var (store, files) = await StoreWithDerivedFilesAsync();

        foreach (var kind in BothKinds)
        {
            Assert.Equal(0, await BoundsReadsOfAsync(store, kind));
        }

        foreach (var file in files)
        {
            var copy = Path.Combine(_tempDir, Guid.NewGuid().ToString("N")[..8] + ".parquet");
            File.Copy(file, copy);
            using var readLock = store.AcquireReadLock(TestContext.Current.CancellationToken);
            using var connection = store.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var kind in BothKinds)
            {
                var read = await QueryStoreReducedSource.BoundsAsync(connection, copy.Replace('\\', '/'), kind, TestContext.Current.CancellationToken);
                Assert.Equal(read, QueryStoreReducedSource.KeptBoundsForTests(file, kind));
                Assert.NotNull(read.MinFirstCt);
            }
        }
    }

    /// <summary>
    /// A file whose bounds are not kept (a start of the process, or a file another build wrote) costs a bounds aggregate on the first read of
    /// each kind. The startup pass keeps them for every file, so the first read after it runs none.
    /// </summary>
    [Fact]
    public async Task TheStartupWarmPass_KeepsTheBoundsOfEveryDerivedFile_SoTheFirstReadRunsNoAggregate()
    {
        var (store, files) = await StoreWithDerivedFilesAsync();
        var token = TestContext.Current.CancellationToken;

        ForgetKept(files);
        foreach (var kind in BothKinds)
        {
            Assert.Equal(files.Length, await BoundsReadsOfAsync(store, kind));
        }

        ForgetKept(files);
        Assert.Equal(files.Length, await QueryStoreDerivedFiles.WarmBoundsAsync(store.ArchivePath, null, token));
        foreach (var kind in BothKinds)
        {
            Assert.Equal(0, await BoundsReadsOfAsync(store, kind));
        }

        Assert.Equal(0, await QueryStoreDerivedFiles.WarmBoundsAsync(store.ArchivePath, null, token));
    }

    /// <summary>
    /// A bounds read that fails does not fail the build whose copy worked: the derived file is at its final name, no temp file is left, and no
    /// bounds are kept, so the first read of the file reads its own.
    /// </summary>
    [Fact]
    public async Task ABoundsReadThatFails_LeavesTheBuildDone_AndTheBoundsNotKept()
    {
        var scope = Path.GetFullPath(_tempDir);
        QueryStoreDerivedFiles.BeforeKeepBoundsForTests = path =>
        {
            if (Path.GetFullPath(path).StartsWith(scope, StringComparison.OrdinalIgnoreCase)) throw new IOException("bounds read failed");
        };
        try
        {
            var (store, files) = await StoreWithDerivedFilesAsync();

            Assert.Empty(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.tmp"));
            foreach (var file in files)
            {
                Assert.False(QueryStoreReducedSource.BoundsAreKept(file));
            }
        }
        finally
        {
            QueryStoreDerivedFiles.BeforeKeepBoundsForTests = null;
        }
    }
}
