/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The Darling FinOps tab loads a sub-tab's data by switching on its POSITIONAL index (the
/// <c>FinOps*SubTabIndex</c> constants), so those constants and the <c>TabItem</c> order in
/// <c>FinOpsTab.xaml</c> are one contract in two files. A constant that points at another tab runs that
/// tab's loader and leaves an empty grid, with no exception and no log line (#1951).
/// </summary>
[Trait("Stage", "Guard")]
public sealed class FinOpsSubTabIndexPinTests
{
    private static readonly (string ConstantName, string TabHeader)[] Expected =
    [
        ("FinOpsUtilizationSubTabIndex", "Utilization"),
        ("FinOpsDatabaseResourcesSubTabIndex", "Database Resources"),
        ("FinOpsStorageGrowthSubTabIndex", "Storage Growth"),
        ("FinOpsLockingSubTabIndex", "Locking &amp; Contention"),
        ("FinOpsDatabaseSizesSubTabIndex", "Database Sizes"),
        ("FinOpsPvsStatsSubTabIndex", "Version Store (PVS)"),
        ("FinOpsOptimizationSubTabIndex", "Optimization"),
        ("FinOpsHighImpactSubTabIndex", "High Impact"),
        ("FinOpsApplicationConnectionsSubTabIndex", "Application Connections"),
        ("FinOpsServerInventorySubTabIndex", "Server Inventory"),
        ("FinOpsIndexAnalysisSubTabIndex", "Index Analysis"),
        ("FinOpsRecommendationsSubTabIndex", "Cost Savings"),
    ];

    [Fact]
    public void EveryDeclaredSubTabIndex_MatchesItsTabItemPosition()
    {
        var xaml = ReadRepoFile(Path.Combine("Darling", "PerformanceMonitor.Darling.Viewer", "FinOpsTab.xaml"));
        var headers = Regex.Matches(xaml, @"<TabItem\s+Header=""([^""]*)""").Select(m => m.Groups[1].Value).ToList();

        foreach (var (constantName, tabHeader) in Expected)
        {
            var field = typeof(FinOpsTab).GetField(constantName, BindingFlags.NonPublic | BindingFlags.Static);
            Assert.True(field is not null, $"FinOpsTab has no constant named {constantName}.");

            var index = (int)field!.GetRawConstantValue()!;
            Assert.True(index >= 0 && index < headers.Count,
                $"{constantName} = {index} but FinOpsTab.xaml has {headers.Count} sub-tabs.");
            Assert.True(string.Equals(headers[index], tabHeader, StringComparison.Ordinal),
                $"{constantName} = {index}, which is the '{headers[index]}' tab, not '{tabHeader}'. "
                + "Selecting that sub-tab runs another tab's loader and renders an empty grid with no error.");
        }
    }
}
