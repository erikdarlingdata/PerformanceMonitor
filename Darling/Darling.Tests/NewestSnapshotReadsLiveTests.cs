/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5516: the file I/O size fact and the perfmon rate facts used to number every row of the window to keep the
/// newest per key (49.0 M and 42.4 M blocks over 13 days on the audited store). They now stop inside the newest
/// snapshot. Text pins on the new shape.
/// </summary>
public sealed class NewestSnapshotReadsTextTests
{
    [Fact]
    public void ThePerfmonRead_TakesTheNewestUsableRowPerCounter_AndNoLongerNumbersTheWindow()
    {
        var sql = PgFactCollector.PerfmonSql;

        Assert.DoesNotContain("ROW_NUMBER", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("ORDER BY collection_time DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT 1", sql, StringComparison.Ordinal);
        Assert.Equal(3, System.Text.RegularExpressions.Regex.Matches(sql, "ORDER BY collection_time DESC").Count);
        foreach (var counter in new[] { "Batch Requests/sec", "SQL Compilations/sec", "SQL Re-Compilations/sec" })
        {
            Assert.Contains($"counter_name = '{counter}'", sql, StringComparison.Ordinal);
        }

        Assert.Contains("sample_interval_seconds > 0", sql, StringComparison.Ordinal);
    }


}
