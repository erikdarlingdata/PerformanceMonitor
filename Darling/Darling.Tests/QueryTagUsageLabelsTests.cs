/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6878: the Resource use by query tag screens (the Darling viewer's dialog and Lite's grid) draw the words the web Query Tag Usage
/// page uses for a section heading and a column header, never the MCP field names (plan_cache, cpu_ms).
/// </summary>
public sealed class QueryTagUsageLabelsTests
{
    private static readonly QueryTagRollupSection[] AllSections =
    [
        QueryTagRollupSection.PlanCache, QueryTagRollupSection.QueryStore, QueryTagRollupSection.Procedures,
        QueryTagRollupSection.BlockingReports, QueryTagRollupSection.BlockingSnapshots, QueryTagRollupSection.Deadlocks,
    ];

    [Fact]
    public void EverySectionAndMeasureTheStoreServes_HasALabel_ThatIsNotAFieldName()
    {
        foreach (var section in AllSections)
        {
            Assert.DoesNotContain('_', QueryTagUsageLabels.SectionTitle(section.Name));
            foreach (var measure in section.Measures)
            {
                Assert.DoesNotContain('_', QueryTagUsageLabels.MeasureLabel(measure.Name));
            }
        }
    }

    [Fact]
    public void ANameWithNoLabel_IsReturnedAsItCame() =>
        Assert.Equal("brand_new_measure", QueryTagUsageLabels.MeasureLabel("brand_new_measure"));
}
