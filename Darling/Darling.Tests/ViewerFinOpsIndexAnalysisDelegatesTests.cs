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

/// <summary>
/// The FinOps Index Analysis reads live once, in <see cref="DarlingFinOpsIndexAnalysisReader"/>. The viewer's partial
/// keeps each <c>XSql</c> constant as an alias of the Storage constant so
/// the viewer's SQL pins read the same text.
/// </summary>
public sealed class ViewerFinOpsIndexAnalysisDelegatesTests
{
    [Fact]
    public void EachViewerSqlConstant_EqualsTheStorageConstant()
    {
        Assert.Equal(DarlingFinOpsIndexAnalysisReader.IndexObjectStatsLatestSql, ViewerDataService.IndexObjectStatsLatestSql);
        Assert.Equal(DarlingFinOpsIndexAnalysisReader.ServerCompressionInfoSql, ViewerDataService.ServerCompressionInfoSql);
    }
}
