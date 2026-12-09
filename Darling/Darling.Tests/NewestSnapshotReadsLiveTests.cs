/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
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

    [Fact]
    public void TheDatabaseSizeFact_RunsTheCheapReadFirst_AndOnlyDroppedOutFilesSendItToTheFullRead()
    {
        var source = File.ReadAllText(Path.Combine(
            RepoRoot(), "Darling", "PerformanceMonitor.Darling.Analysis", "PgFactCollector.Storage.cs"));
        var method = source[source.IndexOf("private async Task CollectDatabaseSizeFactAsync", StringComparison.Ordinal)..];
        method = method[..method.IndexOf("ReportCollectionFailure", StringComparison.Ordinal)];
        Assert.True(
            method.IndexOf("new NpgsqlCommand(DatabaseSizeNewestSql", StringComparison.Ordinal)
            < method.IndexOf("new NpgsqlCommand(DatabaseSizeSql", StringComparison.Ordinal),
            "the cheap read runs first; the full read is the fallback");
        Assert.Contains("if (droppedOut)", method, StringComparison.Ordinal);
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile);
        while (dir is not null
               && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln"))
               && !Directory.Exists(Path.Combine(dir, ".git")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return dir!;
    }
}
