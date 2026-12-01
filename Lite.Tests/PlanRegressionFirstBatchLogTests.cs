/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: the slow two-window cost read's log line says how its first batch was priced: the database list's time, the statement / list
/// ratio and where it came from, the estimated hold and the first hold's actual time. The figures come from the read's own clock, so
/// the tests read which fields the line carries and what ratio it names, never how long anything took.
///
/// <para>Collection <c>app-logger-statics</c>: the tests drain the process-wide log buffer and set the process-wide slow threshold.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class PlanRegressionFirstBatchLogTests : IDisposable
{
    private const string ServerName = "FirstBatchLogServer";
    private const int ServerId = 99941;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_9994_log_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;

    public PlanRegressionFirstBatchLogTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.FromSeconds(2);
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static AnalysisContext Window(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
    };

    /// <summary>The line of a two-window read over the store, with the keep holding <paramref name="remembered"/> for the server when it is set.</summary>
    private async Task<string> ReadLineAsync(double? remembered)
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        var keep = new PlanRegressionCostKeep();
        if (remembered is { } ratio) keep.RememberStatementRatio(ServerId, ratio);
        var anchor = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = keep };
        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(Window(anchor.AddHours(-24)), Window(anchor)));

        return Assert.Single(AppLogger.DrainBufferedLines()
            .Where(l => l.Contains("Plan regression cost read for two windows", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal)));
    }

    private static void AssertFields(string line)
    {
        Assert.Contains("first batch priced from list ", line, StringComparison.Ordinal);
        Assert.Contains(" ms at statement / list ratio ", line, StringComparison.Ordinal);
        Assert.Contains("estimated hold ", line, StringComparison.Ordinal);
        Assert.Contains("actual hold ", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ALineWithNoMeasuredRatio_NamesTheLabConstantsAndTheirTotal()
    {
        var line = await ReadLineAsync(null);

        AssertFields(line);
        Assert.Contains("ratio 28.0 (lab constants)", line, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ALineWithAMeasuredRatio_NamesTheRatioAndItsSource()
    {
        var line = await ReadLineAsync(50);

        AssertFields(line);
        Assert.Contains("ratio 50.0 (measured by an earlier read)", line, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1000, "112.0")]
    [InlineData(5, "28.0")]
    public async Task ALineWithAMeasuredRatioPastABound_NamesTheBoundItUsed(double remembered, string used)
    {
        var line = await ReadLineAsync(remembered);

        AssertFields(line);
        Assert.Contains($"ratio {used} (measured by an earlier read)", line, StringComparison.Ordinal);
    }
}
