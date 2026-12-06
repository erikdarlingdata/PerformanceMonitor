/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The FinOps Inventory reads live once, in <see cref="DarlingFinOpsInventoryReader"/>. The viewer's partial holds no
/// SQL text, calls the reader, and keeps each <c>XSql</c> constant as an alias of the Storage constant so the viewer's
/// SQL pins read the same text.
/// </summary>
public sealed class ViewerFinOpsInventoryDelegatesTests
{
    [Fact]
    public void TheViewerCallsTheStorageInventoryFigures()
    {
        var dir = Path.Combine(Path.GetDirectoryName(ThisFile())!, "..", "PerformanceMonitor.Darling.Viewer");
        var loader = File.ReadAllText(Path.Combine(dir, "FinOpsTab.Loaders.cs")).ReplaceLineEndings("\n");
        Assert.Contains("item.HealthScore = row.HealthScore;", loader, StringComparison.Ordinal);
        Assert.DoesNotContain("FinOpsHealthCalculator.Overall(", loader, StringComparison.Ordinal);
    }

    private static string ThisFile([System.Runtime.CompilerServices.CallerFilePath] string f = "") => f;

    [Fact]
    public void EachViewerSqlConstant_EqualsTheStorageConstant()
    {
        Assert.Equal(DarlingFinOpsInventoryReader.ServerMetricsSql, ViewerDataService.ServerMetricsSql);
        Assert.Equal(DarlingFinOpsInventoryReader.ServerInventorySql, ViewerDataService.ServerInventorySql);
    }
}
