/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4231 stage 3b pins for <see cref="DarlingDataReader.TopProceduresHourlySql"/> and the routed
/// <c>GetTopProceduresByCpuRoutedAsync</c>'s hourly arm. Purely source-level (no live store): the
/// SQL-shape pin RED before this change (the const did not exist); the source pin RED if a future edit ever
/// names <c>procedure_stats_interval_hourly</c> / <c>procedure_stats_hourly</c> directly in the hourly path
/// instead of going through <see cref="PerformanceMonitor.Darling.Storage.RollupCoverage.StitchedRelationSql"/>.
/// </summary>
public sealed class TopProceduresHourlyRoutingTests
{
    /// <summary>
    /// SQL-shape pin: <see cref="DarlingDataReader.TopProceduresHourlySql"/> groups by
    /// (database_name, schema_name, object_name) only — no object_type, the rollup has none — and ranks by
    /// SUM(worker_time_sum) DESC, mirroring TopProceduresSql's CPU-ranking promise. RED before this change: the
    /// const did not exist, so this test would not compile.
    /// </summary>
    [Fact]
    public void TopProceduresHourlySql_GroupsByDatabaseSchemaObject_RanksByWorkerTimeSum()
    {
        var sql = DarlingDataReader.TopProceduresHourlySql;

        Assert.Contains("GROUP BY database_name, schema_name, object_name", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("object_type", sql, StringComparison.Ordinal);
        /* The ranking is the const's anchor; the CPU read is the const expanded to the worker-time sum (#5226). */
        Assert.Contains("ORDER BY rank_metric DESC NULLS LAST", sql, StringComparison.Ordinal);
        Assert.Contains("SUM(worker_time_sum) AS rank_metric", TopRankings.Apply(sql, TopRanking.Cpu, hourly: true), StringComparison.Ordinal);
        Assert.Contains(DarlingDataReader.TopProceduresHourlyFromPlaceholder, sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Source pin (the standing gate rule): <see cref="DarlingDataReader.TopProceduresHourlySql"/> reads its
    /// hourly-tier FROM clause ONLY through the <c>$FROM$</c> placeholder — the constant text itself never
    /// names <c>procedure_stats_interval_hourly</c> or <c>procedure_stats_hourly</c> literally, and the
    /// reader source file's <c>GetTopProceduresByCpuHourlyAsync</c> method builds that placeholder's
    /// substitution ONLY via <c>RollupCoverage.StitchedRelationSql</c>. RED if a future edit inlines either
    /// relation name instead.
    /// </summary>
    [Fact]
    public void TopProceduresHourlySql_NeverNamesRollupRelationDirectly()
    {
        var sql = DarlingDataReader.TopProceduresHourlySql;
        Assert.DoesNotContain("procedure_stats_interval_hourly", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("procedure_stats_hourly", sql, StringComparison.Ordinal);

        var readerPath = FindReaderSourcePath();
        var source = File.ReadAllText(readerPath);
        var methodStart = source.IndexOf("private static async Task<(List<TopProcedureRow> Rows, DateTime? FirstBucket)> GetTopProceduresByCpuHourlyAsync", StringComparison.Ordinal);
        Assert.True(methodStart >= 0, "GetTopProceduresByCpuHourlyAsync not found in DarlingDataReader.cs — the method name may have changed.");

        // Bound the scan to roughly this one method's body (the next top-level member, or end of file).
        var nextMemberStart = source.IndexOf("\n    /* ─────────────────────────── ", methodStart + 1, StringComparison.Ordinal);
        var searchEnd = nextMemberStart >= 0 ? nextMemberStart : source.Length;

        var methodBody = source.Substring(methodStart, (searchEnd > methodStart ? searchEnd : source.Length) - methodStart);
        Assert.Contains("coverage.StitchedRelationSql(", methodBody, StringComparison.Ordinal);
        Assert.DoesNotContain("\"procedure_stats_interval_hourly\"", methodBody, StringComparison.Ordinal);
        Assert.DoesNotContain("FROM procedure_stats_interval_hourly", methodBody, StringComparison.Ordinal);
        Assert.DoesNotContain("FROM procedure_stats_hourly", methodBody, StringComparison.Ordinal);
    }

    /// <summary>
    /// #5329 lane B2 source pin: the procedures read takes the io route through <c>ChooseProceduresHourlyRoute</c> (the one route
    /// table, <c>TopRankings.ChooseHourlyRoute</c>, with no second copy), the hourly arm names <c>procedure_stats_io_hourly</c> and
    /// projects its three sums only on that route, the reads ranking carries the raw retention notice only when it does not read io,
    /// and the procedures tool no longer says only raw carries reads.
    /// </summary>
    [Fact]
    public void TheIoRoute_IsChosenInTheRoutedRead_NamedInTheHourlyArm_AndDisclosedByTheTool()
    {
        var source = File.ReadAllText(FindReaderSourcePath());
        var routed = source.Substring(source.IndexOf("public static async Task<TopProceduresReadResult> GetTopProceduresByCpuRoutedAsync", StringComparison.Ordinal));
        routed = routed[..routed.IndexOf("GetTopProceduresByCpuHourlyAsync(postgres, coverage", StringComparison.Ordinal)];
        Assert.Contains("ChooseProceduresHourlyRoute(rollups, coverage, ranking, startUtc)", routed, StringComparison.Ordinal);
        Assert.Contains("ranking != TopRanking.Reads || ioRoute", routed, StringComparison.Ordinal);
        Assert.DoesNotContain("TopRankings.HourlyCarries(ranking)", routed, StringComparison.Ordinal);

        var chooser = source.Substring(source.IndexOf("public static HourlyRoute ChooseProceduresHourlyRoute", StringComparison.Ordinal));
        chooser = chooser[..chooser.IndexOf("return TopRankings.ChooseHourlyRoute", StringComparison.Ordinal)];
        Assert.Contains("return TopRankings.ChooseHourlyRoute(ranking, startUtc, ioFloor, rawOldest);", source, StringComparison.Ordinal);
        Assert.Contains("TimescaleSupport.ProcedureStatsIoHourlyView", chooser, StringComparison.Ordinal);
        Assert.DoesNotContain("QueryStats", chooser, StringComparison.Ordinal);

        var arm = source.Substring(source.IndexOf("private static async Task<(List<TopProcedureRow> Rows, DateTime? FirstBucket)> GetTopProceduresByCpuHourlyAsync", StringComparison.Ordinal));
        arm = arm[..arm.IndexOf("/* ─────────────────────────── query store", StringComparison.Ordinal)];
        /* #5329: the io FROM goes through StitchedRelationSql like every other hourly relation (no literal relation name). */
        Assert.Contains("var relation = TopProceduresHourlyRelation(coverage, io, startUtc);", arm, StringComparison.Ordinal);
        Assert.Contains("coverage.StitchedRelationSql(relation, \"f\", startUtc, RollupCoverage.StitchTier.Hourly)", arm, StringComparison.Ordinal);
        Assert.DoesNotContain("collect.{TimescaleSupport.ProcedureStatsIoHourlyView} AS f", arm, StringComparison.Ordinal);
        Assert.Contains("io ? TimescaleSupport.ProcedureStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.ProcedureStatsHourlyView, startUtc)", source, StringComparison.Ordinal);
        Assert.Contains("TopRankings.HourlyIoSums", arm, StringComparison.Ordinal);

        var tool = File.ReadAllText(Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingMcpDataTools.cs"));
        Assert.DoesNotContain("which only raw procedure_stats carries (the hourly rollup keeps CPU", tool, StringComparison.Ordinal);
        Assert.Contains("procedure_stats_io_hourly", tool, StringComparison.Ordinal);
        Assert.Contains("hourly && !routed.IoRoute ? (long?)null : r.TotalLogicalReads", tool, StringComparison.Ordinal);
    }

    private static string FindReaderSourcePath()
        => Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingDataReader.cs");

    private static string RepoRoot([CallerFilePath] string thisFile = "")
        => Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", ".."));
}
