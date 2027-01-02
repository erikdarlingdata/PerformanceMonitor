/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #2544, the buffers slice. Every assertion here pins a correctness trap that was measured rather than
/// reasoned about — the filenode join in particular, where the query every published example writes loses
/// any table that has ever been rewritten.
/// </summary>
public class PgBufferUsageCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static string Sql()
        => PgBufferUsageCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 42,
            ServerName = "pg-target",
            CollectionTime = new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
            },
            ExcludedDatabases = Array.Empty<string>(),
        }).Text;

    /// <summary>
    /// Both totals come from a window over the SAME scan. A second query, or
    /// <c>pg_buffercache_summary()</c> alongside the view, would sample a moving pool twice and the
    /// disagreement would land in the percentage a reader computes.
    /// </summary>
    [Fact]
    public void PoolTotals_ComeFromTheSameScan()
    {
        var sql = Sql();

        Assert.Equal(2, Regex.Matches(sql, @"OVER \(\)").Count);
        Assert.DoesNotContain("pg_buffercache_summary", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void AppliesTo_EveryPostgresTarget()
    {
        foreach (var major in new[] { 13, 14, 16, 17, 18 })
        {
            Assert.True(PgBufferUsageCollector.Instance.AppliesTo(
                new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major }));
        }
    }

    /// <summary>One SELECT alias per payload column, in order — a mismatch is a silently shifted binary
    /// COPY, which writes every value into the wrong column rather than failing.</summary>
    [Fact]
    public void SelectAliases_MatchThePayloadOrder()
    {
        var expected = PgBufferUsageCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray();

        var lines = Sql().Split('\n');
        var outerSelect = Array.FindLastIndex(lines, l => l.TrimEnd() == "SELECT");

        Assert.True(outerSelect >= 0, "the outer SELECT is no longer where this test looks for it");

        var selected = lines
            .Skip(outerSelect)
            .Where(line => !line.TrimStart().StartsWith("FROM", StringComparison.Ordinal)
                        && !line.TrimStart().StartsWith("LEFT JOIN", StringComparison.Ordinal))
            .Select(line => Regex.Match(line, @"\bAS\s+([a-z_]+),?\s*$"))
            .Where(m => m.Success)
            .Select(m => m.Groups[1].Value)
            .ToArray();

        Assert.Equal(expected, selected);
    }
}
