/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the shape of the shared per-collection combine every cpu_scheduler_stats reader uses (#5710): a collection
/// written before the collector fix can be split across several rows that share one <c>collection_time</c>, and the
/// readers fold them back into one. The live arms (Darling's PostgreSQL store, Lite's DuckDB file) run the text; these
/// pins hold its rule where no database is needed.
/// </summary>
public sealed class CpuSchedulerCollectionSqlTests
{
    [Fact]
    public void CombinedColumns_NameEveryColumnTheCollectorStores_UnderItsStoredName()
    {
        foreach (var column in CpuSchedulerStatsCollector.Instance.PayloadColumns)
        {
            Assert.Contains($" AS {column.Name}", CpuSchedulerCollectionSql.CombinedColumns, StringComparison.Ordinal);
        }

        Assert.StartsWith("collection_time,", CpuSchedulerCollectionSql.CombinedColumns.TrimStart(), StringComparison.Ordinal);
    }
}
