/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>PG_LOCAL_STORAGE_LOW</c> (#12056): the newest <c>FreeLocalStorage</c> reading of an Aurora instance, graded below 10 percent of
/// the total when the total is known and below 5 GB when it is not. Quiet with no stored signal, which is what a stock PostgreSQL
/// target has.
/// </summary>
public sealed class PgTargetLocalStorageTests
{
    private const double Gb = 1024.0 * 1024 * 1024;
    private static readonly DateTime s_now = new(2026, 12, 18, 12, 0, 0, DateTimeKind.Utc);

    private static Fact Low(double freeBytes, double? totalBytes = null)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.TempSource,
            Key = PgTargetFactKeys.LocalStorageLow,
            Value = freeBytes,
            ServerId = 1,
        };
        if (totalBytes is { } total) fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = total;
        return fact;
    }

    [Theory]
    [InlineData(4.9 * Gb)]
    [InlineData(1.0 * Gb)]
    [InlineData(0.0)]
    public void WithNoTotal_FiresUnderFiveGigabytes(double free)
    {
        var fact = Low(free);

        var score = PgTargetScorer.ScoreBase(fact);

        Assert.True(score >= 0.5, $"{free} bytes free scored {score}");
        Assert.Equal(0, fact.Metadata["threshold_lineage"]);
    }

    [Theory]
    [InlineData(5.0 * Gb)]
    [InlineData(5.1 * Gb)]
    [InlineData(500.0 * Gb)]
    public void WithNoTotal_IsQuietAtOrAboveFiveGigabytes(double free)
    {
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Low(free)));
    }

    [Theory]
    [InlineData(99.0 * Gb, 1000.0 * Gb)]
    [InlineData(10.0 * Gb, 1000.0 * Gb)]
    [InlineData(1.0 * Gb, 20.0 * Gb)]
    public void WithATotal_FiresUnderTenPercent_EvenWhenAboveFiveGigabytes(double free, double total)
    {
        var score = PgTargetScorer.ScoreBase(Low(free, total));

        Assert.True(score >= 0.5, $"{free} of {total} bytes free scored {score}");
    }

    [Theory]
    [InlineData(100.0 * Gb, 1000.0 * Gb)]
    [InlineData(400.0 * Gb, 1000.0 * Gb)]
    [InlineData(4.0 * Gb, 20.0 * Gb)]
    public void WithATotal_IsQuietAtOrAboveTenPercent_EvenWhenUnderFiveGigabytes(double free, double total)
    {
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Low(free, total)));
    }

    [Fact]
    public void TheGrade_RisesAsTheReadingFalls_AndTopsOutAtHalfTheBar()
    {
        var atBar = PgTargetScorer.ScoreBase(Low(4.99 * Gb));
        var quarter = PgTargetScorer.ScoreBase(Low(3.75 * Gb));
        var half = PgTargetScorer.ScoreBase(Low(2.5 * Gb));
        var empty = PgTargetScorer.ScoreBase(Low(0));

        Assert.InRange(atBar, 0.5, 0.51);
        Assert.True(quarter > atBar && quarter < half);
        Assert.Equal(1.0, half, 6);
        Assert.Equal(1.0, empty, 6);
    }

    [Fact]
    public void NoStoredSignal_EmitsNoFact_AndAStockPostgresTargetStoresNone()
    {
        Assert.Null(PgTargetFactCollector.NewestLocalStorage([]));

        /* Another signal alone is not a local storage reading: an RDS instance publishes FreeStorageSpace, not FreeLocalStorage. */
        var other = new DarlingPgInstanceEventsReader.PgInstanceSignalRow("db-1", "FreeStorageSpace", 1 * Gb, "Bytes", s_now);
        Assert.Null(PgTargetFactCollector.NewestLocalStorage([other]));
    }

    [Fact]
    public void TheNewestFreeLocalStorageReading_Wins_AndTheLowestOnATie()
    {
        var older = new DarlingPgInstanceEventsReader.PgInstanceSignalRow("db-1", "FreeLocalStorage", 1 * Gb, "Bytes", s_now.AddMinutes(-10));
        var newer = new DarlingPgInstanceEventsReader.PgInstanceSignalRow("db-1", "FreeLocalStorage", 80 * Gb, "Bytes", s_now);
        var tied = new DarlingPgInstanceEventsReader.PgInstanceSignalRow("db-2", "FreeLocalStorage", 30 * Gb, "Bytes", s_now);
        var noise = new DarlingPgInstanceEventsReader.PgInstanceSignalRow("db-1", "FreeStorageSpace", 1 * Gb, "Bytes", s_now.AddMinutes(1));

        var best = PgTargetFactCollector.NewestLocalStorage([older, newer, noise, tied]);

        Assert.NotNull(best);
        Assert.Equal(30 * Gb, best!.Value.Value);
    }

    [Fact]
    public void TheAdvice_PointsAtTempFileEventsAndWorkMem_AndNamesOnlyPgOrAnalysisTools()
    {
        var fact = Low(2 * Gb);
        new FactScorer().ScoreAll([fact]);
        var lookup = new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact };

        var block = PgTargetAdvice.Compose(PgTargetFactKeys.LocalStorageLow, lookup)!;

        Assert.Contains("2 GB free", block.Headline, StringComparison.Ordinal);
        Assert.Contains("get_pg_log_events", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("temp_file", block.Investigation, StringComparison.Ordinal);
        Assert.Contains("work_mem", block.Remediation, StringComparison.Ordinal);
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.LocalStorageLow));

        var tools = PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.LocalStorageLow)!;
        Assert.Equal("get_pg_log_events", tools[0].Tool);
        Assert.All(tools, t => Assert.StartsWith("get_pg_", t.Tool, StringComparison.Ordinal));
    }
}
