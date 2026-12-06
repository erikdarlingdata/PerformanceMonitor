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

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    /// <summary>
    /// Two Regular runs of one query of one database under two plans, last executed half an hour before <paramref name="anchor"/> and
    /// collected a minute later: inside both windows' scans and after neither window's end. The query has two plans, so the cost read's
    /// key pass lists its database, with its two rows.
    /// </summary>
    private void SeedTwoListedRows(DateTime anchor)
    {
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        var lastExecution = anchor.AddMinutes(-30);

        /* Synchronous on purpose: the store's lock is thread-affine, so no await sits between taking it and letting it go. */
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var (id, plan) in new[] { (1, 11), (2, 12) })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount)
VALUES ({id}, {Ts(lastExecution.AddMinutes(1))}, {ServerId}, '{ServerName}', 'ListedDb', 1, {plan}, 'Regular', {Ts(lastExecution.AddHours(-1))}, {Ts(lastExecution)},
     'SELECT 1 FROM dbo.t1', '0xQ1', 30, 20000.0, 40000.0, '0xPLAN{plan}', false, 0, 1, {Ts(lastExecution.AddHours(-1))}, 10)";
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>The line of a two-window read over the store, which holds two listed rows when <paramref name="listedRows"/> and none otherwise.</summary>
    private async Task<string> ReadLineAsync(bool listedRows)
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();
        var anchor = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified);
        if (listedRows) SeedTwoListedRows(anchor);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(Window(anchor.AddHours(-24)), Window(anchor)));

        return Assert.Single(
            AppLogger.DrainBufferedLines(),
            l => l.Contains("Plan regression cost read for two windows", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
    }

    [Fact]
    public async Task ALine_NamesTheListedRowsTheCostPerRowAndTheEstimatedAndActualHold()
    {
        var line = await ReadLineAsync(listedRows: true);

        Assert.Contains("first hold priced from 2 listed rows at ", line, StringComparison.Ordinal);
        Assert.Contains("first hold priced from ", line, StringComparison.Ordinal);
        Assert.Contains(" listed rows at ", line, StringComparison.Ordinal);
        Assert.Contains($"{DuckDbFactCollector.PlanRegressionStatementRowMicroseconds:0.00} microseconds a row plus {(long)DuckDbFactCollector.PlanRegressionStatementFixedCost.TotalMilliseconds} ms", line, StringComparison.Ordinal);
        Assert.Contains("estimated hold ", line, StringComparison.Ordinal);
        Assert.Contains("actual hold ", line, StringComparison.Ordinal);
        Assert.DoesNotContain("ratio", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// #9994: a read whose database list names none runs no cost statement, so no first hold is priced and the line carries no account of
    /// one. It still says the statement time, the rows (none), the read lock wait and the longest hold, which is the list's own.
    /// </summary>
    [Fact]
    public async Task ALineOfAReadWithNoListedRow_CarriesNoFirstHoldAccount_BecauseNoHoldWasPriced()
    {
        var line = await ReadLineAsync(listedRows: false);

        Assert.Contains(" ms for 0 and 0 rows (read lock wait ", line, StringComparison.Ordinal);
        Assert.Contains("longest single read lock hold ", line, StringComparison.Ordinal);
        Assert.DoesNotContain("first hold priced from ", line, StringComparison.Ordinal);
        Assert.DoesNotContain("estimated hold ", line, StringComparison.Ordinal);
        Assert.DoesNotContain("actual hold ", line, StringComparison.Ordinal);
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
