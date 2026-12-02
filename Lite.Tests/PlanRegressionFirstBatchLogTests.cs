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
/// #9994: the slow two-window cost read's log line says how its first hold was priced: the rows the database list returned, the cost
/// for each row, the estimated hold and the first hold's actual time. The figures come from the read's own clock, so the test reads
/// which fields the line carries, never how long anything took.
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
        ReadLockWaitTally.SlowReadThreshold = ReadLockWaitTally.DefaultSlowReadThreshold;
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

    /// <summary>The line of a two-window read over the store.</summary>
    private async Task<string> ReadLineAsync()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        var anchor = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(Window(anchor.AddHours(-24)), Window(anchor)));

        return Assert.Single(
            AppLogger.DrainBufferedLines(),
            l => l.Contains("Plan regression cost read for two windows", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
    }

    [Fact]
    public async Task ALine_NamesTheListedRowsTheCostPerRowAndTheEstimatedAndActualHold()
    {
        var line = await ReadLineAsync();

        Assert.Contains("first hold priced from ", line, StringComparison.Ordinal);
        Assert.Contains(" listed rows at ", line, StringComparison.Ordinal);
        Assert.Contains($"{DuckDbFactCollector.PlanRegressionStatementRowMicroseconds:0.00} microseconds a row plus {(long)DuckDbFactCollector.PlanRegressionStatementFixedCost.TotalMilliseconds} ms", line, StringComparison.Ordinal);
        Assert.Contains("estimated hold ", line, StringComparison.Ordinal);
        Assert.Contains("actual hold ", line, StringComparison.Ordinal);
        Assert.DoesNotContain("ratio", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// #9994: a window of a compare takes its failures from the compare's one read of both windows and runs no statement for them, so
    /// its own line says it waited for that read, never that it read failures itself with a read lock wait of its own. Each window
    /// logs a line of its own. The test reads which words the line carries, never how long anything took.
    /// </summary>
    [Fact]
    public async Task AWindowHandedTheComparesFailures_SaysItWaitedForThatRead_AndNotThatItReadThemItself()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        var anchor = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        await collector.CollectFactsForBothAsync(Window(anchor.AddHours(-24)), Window(anchor), pairCostReads: true);

        /* Not vacuous: the one read of both windows ran and no window read its own. */
        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);

        var lines = AppLogger.DrainBufferedLines()
            .Where(l => l.Contains("Plan regression read took", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal))
            .ToList();
        Assert.Equal(2, lines.Count);
        Assert.All(lines, line =>
        {
            Assert.Contains("failures taken from the compare's one read of both windows for 0 rows (waited ", line, StringComparison.Ordinal);
            Assert.DoesNotContain("failures read ", line, StringComparison.Ordinal);
        });
    }
}
