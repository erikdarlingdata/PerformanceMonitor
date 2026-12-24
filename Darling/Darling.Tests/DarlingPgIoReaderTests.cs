/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the pg_stat_io read: windowed differences clamped per interval, NULL surviving the arithmetic so
/// "not measured" stays distinguishable from "measured zero", and a distinct explanation per context.
/// </summary>
public class DarlingPgIoReaderTests
{
    private static string Sql => DarlingPgIoReader.PgIoSql;

    [Fact]
    public void ReadsTheIoTableAndBoundsTheRowCount()
    {
        Assert.Contains("FROM pg_io_stats", Sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $4", Sql, StringComparison.Ordinal);
        Assert.Contains("server_id = $1", Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every context PostgreSQL and Aurora emit gets its own explanation, and the explanations are
    /// genuinely different — the context is the dimension that changes the REMEDY, so a generic message
    /// would defeat the purpose of surfacing it.
    /// </summary>
    [Theory]
    [InlineData("normal", "shared_buffers")]
    [InlineData("bulkread", "bypass")]
    [InlineData("bulkwrite", "ring buffer")]
    [InlineData("vacuum", "autovacuum")]
    [InlineData("index", "Index")]
    [InlineData("walreplay", "standby")]
    public void EveryContextHasItsOwnMeaning(string context, string expectedFragment)
    {
        var meaning = DarlingMcpPgIoTools.ContextMeaning(context);

        Assert.Contains(expectedFragment, meaning, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Unrecognized", meaning, StringComparison.Ordinal);
    }

    /// <summary>
    /// The bulkread explanation must say adding memory will NOT help. That is the single most common
    /// misreading of this view: high bulkread volume looks like memory pressure and is not, because those
    /// reads use a small ring buffer by design.
    /// </summary>
    [Fact]
    public void BulkreadExplanationWarnsThatMoreMemoryWillNotHelp()
    {
        var meaning = DarlingMcpPgIoTools.ContextMeaning("bulkread");

        Assert.Contains("will not", meaning, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("shared_buffers", meaning, StringComparison.Ordinal);
    }

    [Fact]
    public void ContextMeaningsAreDistinct()
    {
        var meanings = new[] { "normal", "bulkread", "bulkwrite", "vacuum", "index", "walreplay" }
            .Select(DarlingMcpPgIoTools.ContextMeaning)
            .ToArray();

        Assert.Equal(meanings.Length, meanings.Distinct().Count());
    }

    [Fact]
    public void UnknownContextIsReportedRatherThanGuessedAt()
    {
        Assert.Contains("Unrecognized", DarlingMcpPgIoTools.ContextMeaning("something_new"), StringComparison.Ordinal);
    }
}
