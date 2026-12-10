/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The viewer's Storage Growth SQL constants are the storage reader's constants.</summary>
public sealed class ViewerFinOpsStorageGrowthDelegatesTests
{
    [Fact]
    public void EachViewerConstant_IsTheStorageConstant()
    {
        Assert.Equal(DarlingFinOpsStorageGrowthReader.StorageGrowthSql, ViewerDataService.StorageGrowthSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.ObjectGrowthBoundsSql, ViewerDataService.ObjectGrowthBoundsSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.ObjectGrowthSummarySql, ViewerDataService.ObjectGrowthSummarySql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.ObjectGrowthSeriesSql, ViewerDataService.ObjectGrowthSeriesSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.ObjectIndexDetailSql, ViewerDataService.ObjectIndexDetailSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.DatabaseSizeSnapshotWindowedProbeSql, ViewerDataService.DatabaseSizeSnapshotWindowedProbeSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.DatabaseSizeSnapshotFallbackProbeSql, ViewerDataService.DatabaseSizeSnapshotFallbackProbeSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.DatabaseSizeLatestSnapshotWindowedProbeSql, ViewerDataService.DatabaseSizeLatestSnapshotWindowedProbeSql);
        Assert.Equal(DarlingFinOpsStorageGrowthReader.DatabaseSizeLatestSnapshotFallbackProbeSql, ViewerDataService.DatabaseSizeLatestSnapshotFallbackProbeSql);
    }
}
