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
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: <see cref="PgFactCollector.PlanAdvisorySql"/> runs in a transaction of its own with the two parallel-plan costs at
/// zero (<see cref="PgFactCollector.PlanAdvisoryParallelCostsSql"/>), as the parameter sensitivity read over the same rows does
/// (#8570), and with sorts off (<see cref="PgFactCollector.PlanAdvisorySortOffSql"/>) right after the first-row stamp. The first
/// test holds the statement's rows under a parallel plan, and under the collector's full sequence (the pair plus sorts off), to
/// its rows under a serial one. The second holds the collector to setting the costs before the statement and sorts off between the
/// stamp and the statement, in the same transaction, and to the MISSING_INDEX and PLAN_WARNING facts the serial rows give.
///
/// <para>#1776 own-store: mints its own scratch database (<see cref="ScratchPostgres"/>).</para>
/// </summary>
public sealed class PlanAdvisoryParallelPlanLiveTests
{
    private const int ServerId = -857_011;
    private const string ServerName = "PlanAdvisoryParallelSrv";

    /// <summary>One plan with a missing index and a plan warning (a function wrapped round a column).</summary>
    private static string Plan(string column, double impact) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"" + WebUtility.HtmlEncode($"SELECT * FROM dbo.t WHERE UPPER({column}) = 1") + "\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + "StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + "<MissingIndexes><MissingIndexGroup Impact=\"" + impact.ToString(System.Globalization.CultureInfo.InvariantCulture) + "\">"
        + "<MissingIndex Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\"><ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[" + column + "]\" ColumnId=\"1\"/></ColumnGroup></MissingIndex>"
        + "</MissingIndexGroup></MissingIndexes>"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "<Predicate><ScalarOperator ScalarString=\"" + WebUtility.HtmlEncode($"upper([db].[dbo].[t].[{column}])=(1)") + "\"><Const ConstValue=\"(1)\"/></ScalarOperator></Predicate>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>
    /// Forty plans, each in six snapshots of the window, every row of a plan with the plan's own cost plus a distinct amount, so
    /// the ten the statement returns are the same ten under any plan: the cost ranks them, and no two rows tie.
    /// </summary>
    private static async Task<(ScratchPostgres Scratch, DateTime PeriodEnd)> SeedStoreAsync(string baseConnection, CancellationToken ct)
    {
        var periodEnd = LiveClock.AnchoredEndNotAfterNow();
        var scratch = await ScratchPostgres.CreateAsync(baseConnection, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        for (var p = 1; p <= 40; p++)
        {
            for (var s = 0; s < 6; s++)
            {
                await using var insert = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle, query_plan_xml, delta_worker_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)", connection);
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(periodEnd.AddMinutes(-(10 * s) - 5));
                insert.Parameters.AddWithValue(ServerId);
                insert.Parameters.AddWithValue(ServerName);
                insert.Parameters.AddWithValue("Db" + (p % 3));
                insert.Parameters.AddWithValue("0xQ" + p);
                insert.Parameters.AddWithValue("0xP" + p);
                insert.Parameters.AddWithValue("0xH" + p);
                insert.Parameters.AddWithValue(Plan("c_" + p, 10 + p));
                insert.Parameters.AddWithValue(1_000_000L * p + s);
                await insert.ExecuteNonQueryAsync(ct);
            }
        }

        await using (var analyze = new NpgsqlCommand("ANALYZE query_stats", connection))
            await analyze.ExecuteNonQueryAsync(ct);

        return (scratch, periodEnd);
    }

    private static void AddWindow(NpgsqlCommand command, DateTime periodEnd)
    {
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(periodEnd.AddHours(-4));
        command.Parameters.AddWithValue(periodEnd);
    }

    /// <summary>The plan text of every row of the statement, in the statement's own order.</summary>
    private static async Task<List<string>> ReadPlansAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string settings, DateTime periodEnd, CancellationToken ct)
    {
        await using (var set = new NpgsqlCommand(settings, connection, transaction))
            await set.ExecuteNonQueryAsync(ct);

        await using var command = new NpgsqlCommand(PgFactCollector.PlanAdvisorySql, connection, transaction);
        AddWindow(command, periodEnd);
        var plans = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            plans.Add(reader.GetString(0));
        return plans;
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime periodEnd, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN " + PgFactCollector.PlanAdvisorySql, connection, transaction);
        AddWindow(command, periodEnd);
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            lines.Add(reader.GetString(0));
        return string.Join("\n", lines);
    }

    /// <summary>
    /// The lab table is far under the planner's parallel scan floors, so the parallel arm lowers them as well: the rows are
    /// then read through a Gather, which the plan shows, and compared with a read that has no worker to use.
    /// </summary>
    [Fact]
    public async Task PlanAdvisorySql_ParallelPlan_ReturnsTheSerialRows()
    {
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live plan advisory parallel plan test.");
        var ct = TestContext.Current.CancellationToken;

        var (scratch, periodEnd) = await SeedStoreAsync(baseConnection!, ct);
        await using var _ = scratch;
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        List<string> serial;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
            serial = await ReadPlansAsync(connection, transaction, "SET LOCAL max_parallel_workers_per_gather TO 0", periodEnd, ct);

        List<string> parallel;
        string plan;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            parallel = await ReadPlansAsync(connection, transaction,
                PgFactCollector.PlanAdvisoryParallelCostsSql
                + "; SET LOCAL min_parallel_table_scan_size TO 0; SET LOCAL min_parallel_index_scan_size TO 0; SET LOCAL max_parallel_workers_per_gather TO 2",
                periodEnd, ct);
            plan = await ExplainAsync(connection, transaction, periodEnd, ct);
        }

        /* The collector's sequence: the pair, then sorts off. The statement keeps its window, DISTINCT ON and LIMIT sorts, which have no other path. */
        List<string> collectorSettings;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            collectorSettings = await ReadPlansAsync(connection, transaction,
                PgFactCollector.PlanAdvisoryParallelCostsSql + "; " + PgFactCollector.PlanAdvisorySortOffSql
                + " SET LOCAL min_parallel_table_scan_size TO 0; SET LOCAL min_parallel_index_scan_size TO 0; SET LOCAL max_parallel_workers_per_gather TO 2",
                periodEnd, ct);
        }

        Assert.Contains("Gather", plan, StringComparison.Ordinal);
        Assert.Equal(10, serial.Count);
        Assert.Equal(serial, parallel);
        Assert.Equal(serial, collectorSettings);
    }

    [Fact]
    public async Task PlanAdvisoryFacts_ReadUnderZeroParallelCosts_AreTheFactsOfTheSerialRows()
    {
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live plan advisory parallel plan test.");
        var ct = TestContext.Current.CancellationToken;

        var (scratch, periodEnd) = await SeedStoreAsync(baseConnection!, ct);
        await using var _ = scratch;

        List<string> serial;
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await using var transaction = await connection.BeginTransactionAsync(ct);
            serial = await ReadPlansAsync(connection, transaction, "SET LOCAL max_parallel_workers_per_gather TO 0", periodEnd, ct);
        }

        var log = new NpgsqlMessages();
        await using var countedStore = new NpgsqlDataSourceBuilder(scratch.ConnectionString).UseLoggerFactory(log).Build();
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = periodEnd.AddHours(-4),
            TimeRangeEnd = periodEnd,
            ServerUtcOffset = TimeSpan.Zero,
        };
        var facts = await new PgFactCollector(countedStore).CollectFactsAsync(context);

        /* The two costs are set once for each of the two statements that set them, parameter sensitivity and plan advisory, ahead of
           the statement. Npgsql logs a command of two statements as a batch, so the message is matched on each statement. */
        var all = log.All();
        var settings = all.Select((m, i) => (m, i))
            .Where(x => x.m.StartsWith("Executing ", StringComparison.Ordinal)
                && x.m.Contains("SET LOCAL parallel_setup_cost TO 0", StringComparison.Ordinal)
                && x.m.Contains("SET LOCAL parallel_tuple_cost TO 0", StringComparison.Ordinal))
            .Select(x => x.i).ToList();
        var statement = all.FindIndex(m => m.StartsWith("Executing ", StringComparison.Ordinal) && m.Contains(PgFactCollector.PlanAdvisorySql.Trim(), StringComparison.Ordinal));
        Assert.True(statement >= 0, "the collector did not run the plan advisory statement");
        Assert.Equal(2, settings.Count);
        Assert.Contains(settings, i => i < statement);

        /* #11356: sorts off is the last thing set before the statement, and after the plan advisory first-row stamp (the nearest
           MIN(collection_time) read before it), so the stamp's own read keeps its plan. */
        var sortOffText = PgFactCollector.PlanAdvisorySortOffSql.TrimEnd(';');
        var executing = all.Where(m => m.StartsWith("Executing ", StringComparison.Ordinal)).ToList();
        Assert.Single(executing, m => m.Contains(sortOffText, StringComparison.Ordinal));
        var sortOff = executing.FindIndex(m => m.Contains(sortOffText, StringComparison.Ordinal));
        var statementAmongExecuting = executing.FindIndex(m => m.Contains(PgFactCollector.PlanAdvisorySql.Trim(), StringComparison.Ordinal));
        Assert.Equal(statementAmongExecuting - 1, sortOff);
        var stamp = executing.FindLastIndex(sortOff, m => m.Contains("MIN(collection_time)", StringComparison.Ordinal));
        Assert.True(stamp >= 0, "the plan advisory first-row stamp did not run before sorts were turned off");

        /* The plans the fact parses are the serial rows, and the facts are what those plans give. */
        Assert.Equal(serial, context.PlanAdvisoryPlanXmls);
        var summary = PlanAdvisoryAggregator.SummarizeCancellable(serial, AnalyzerConfig.Default, ct);
        var missingIndex = Assert.Single(facts, f => f.Key == "MISSING_INDEX");
        Assert.Equal(summary.MissingIndexCount, missingIndex.Value);
        Assert.Equal(summary.MissingIndexCount, missingIndex.Metadata["index_count"]);
        Assert.Equal(summary.MaxImpact, missingIndex.Metadata["max_impact"]);
        var warning = Assert.Single(facts, f => f.Key == "PLAN_WARNING");
        Assert.Equal(summary.WarningCount, warning.Value);
        Assert.Equal(summary.WarningCount, warning.Metadata["warning_count"]);
        Assert.Equal(summary.CriticalCount, warning.Metadata["critical_count"]);
    }

    /// <summary>Every Npgsql log message of a data source, in the order logged.</summary>
    private sealed class NpgsqlMessages : Microsoft.Extensions.Logging.ILoggerFactory, Microsoft.Extensions.Logging.ILogger
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _messages = new();

        public List<string> All() => [.. _messages];

        public void AddProvider(Microsoft.Extensions.Logging.ILoggerProvider provider) { }

        public Microsoft.Extensions.Logging.ILogger CreateLogger(string categoryName) => this;

        public void Dispose() { }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => logLevel >= Microsoft.Extensions.Logging.LogLevel.Debug;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                _messages.Enqueue(formatter(state, exception));
        }
    }
}
