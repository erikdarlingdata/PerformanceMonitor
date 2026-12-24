/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary><see cref="ViewerDataService.GetPgDataStartAsync"/> over a sparse baseline table (#12887).</summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to create and drop its own database through ScratchPostgres. */
public sealed class ViewerSparseBaselineDataStartLiveTests
{
    [Fact]
    public async Task TheBlockingAndReplicationGrids_OnAServerCollectedAllAlong_ShowNoDataStart_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SparseBaselineStore.CreateAsync(ct);
        var end = store.End;
        var start = end.AddDays(-7);
        await using var viewer = new ViewerDataService(store.ConnectionString);

        await store.SeedServerAsync(-128874, "sparse-viewer", "pg_blocking", end.AddDays(-45), ct);
        await store.SeedRowAsync("pg_blocking_edges", -128874, "sparse-viewer", end.AddHours(-1), ct);
        await store.SeedServerAsync(-128875, "sparse-viewer-repl", "pg_replication_stats", end.AddDays(-45), ct);
        await store.SeedRowAsync("pg_replication_stats", -128875, "sparse-viewer-repl", end.AddHours(-1), ct);

        Assert.False(RawWindowFloor.IsTruncated(await viewer.GetPgDataStartAsync("pg_blocking_edges", -128874, start, end, ct), start));
        Assert.False(RawWindowFloor.IsTruncated(await viewer.GetPgDataStartAsync("pg_replication_stats", -128875, start, end, ct), start));
    }
}
