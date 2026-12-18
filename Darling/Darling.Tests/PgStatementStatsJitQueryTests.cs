/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12054: the statement stats read names the JIT columns only where pg_stat_statements has them (1.10, PostgreSQL 15), and a typed NULL below
/// that, because a column reference is resolved at parse time and an absent one fails the whole read. The deviation is the extension's own
/// column, <c>stddev_time</c> before 1.8. Both are selected at the end of the list, after the database name, so no stored ordinal moves.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PgStatementStatsJitQueryTests
{
    [Theory]
    [InlineData(13, "1.8")]
    [InlineData(14, "1.9")]
    [InlineData(15, "1.9")]
    public void AnExtensionBelow110ReadsTypedNullsForTheJitColumns(int major, string extensionVersion)
    {
        var sql = PgStatementStatsCollector.BuildQueryText(major, isAurora: false, extensionVersion);

        Assert.DoesNotContain("jit_functions::bigint", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("jit_generation_time::double precision", sql, StringComparison.Ordinal);
        Assert.Contains("AS jit_functions", sql, StringComparison.Ordinal);
        Assert.Contains("AS jit_emission_time", sql, StringComparison.Ordinal);
        Assert.Contains("stddev_exec_time::double precision", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Extension110ReadsTheJitColumnsAndAnOldOneReadsTheOldDeviationName()
    {
        var jit = PgStatementStatsCollector.BuildQueryText(15, isAurora: false, "1.10");
        Assert.Contains("jit_functions::bigint", jit, StringComparison.Ordinal);
        Assert.Contains("jit_generation_time::double precision", jit, StringComparison.Ordinal);
        Assert.Contains("jit_inlining_time::double precision", jit, StringComparison.Ordinal);
        Assert.Contains("jit_optimization_time::double precision", jit, StringComparison.Ordinal);
        Assert.Contains("jit_emission_time::double precision", jit, StringComparison.Ordinal);

        var old = PgStatementStatsCollector.BuildQueryText(11, isAurora: false, "1.6");
        Assert.Contains("stddev_time::double precision", old, StringComparison.Ordinal);
        Assert.DoesNotContain("stddev_exec_time::", old, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(15, "1.10", false)]
    [InlineData(16, "1.10", false)]
    [InlineData(17, "1.11", true)]
    [InlineData(18, "1.12", true)]
    public void DeformTimeIsReadFromExtension111AndATypedNullBelowIt(int major, string extensionVersion, bool reads)
    {
        var sql = PgStatementStatsCollector.BuildQueryText(major, isAurora: false, extensionVersion);

        Assert.Equal(reads, sql.Contains("jit_deform_time::double precision", StringComparison.Ordinal));
        Assert.Contains("AS jit_deform_time", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void AuroraFollowsTheServerMajorForDeformTime()
    {
        Assert.DoesNotContain("jit_deform_time::double precision", PgStatementStatsCollector.BuildQueryText(16, isAurora: true), StringComparison.Ordinal);
        Assert.Contains("jit_deform_time::double precision", PgStatementStatsCollector.BuildQueryText(17, isAurora: true), StringComparison.Ordinal);
    }

    [Fact]
    public void AuroraFollowsTheServerMajorForTheJitColumns()
    {
        Assert.DoesNotContain("jit_functions::bigint", PgStatementStatsCollector.BuildQueryText(14, isAurora: true), StringComparison.Ordinal);
        Assert.Contains("jit_functions::bigint", PgStatementStatsCollector.BuildQueryText(15, isAurora: true), StringComparison.Ordinal);
    }
}
