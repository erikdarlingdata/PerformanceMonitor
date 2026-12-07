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
using System.Reflection;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10800: the stage a query_store per-database read failed in, read from the line SQL Server reports for the error. SQL Server
/// numbers an error raised inside the nested sp_executesql string from that string's first line, and reports a statement's error
/// on a line of that statement, so each line of each staged statement must name its own stage, in the normal shape and the retry
/// shape alike.
/// </summary>
public sealed class QueryStoreFailedStageTests
{
    private static CollectorContext Context(bool fetchTextSeparately) => new()
    {
        ServerId = 1,
        ServerName = "test-server",
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { IsAzureSqlDb = false, Engine = CollectorTargetEngine.SqlServer },
        CollectionTime = new DateTime(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc),
        EnumerationProbeResult = 16,
        FetchQueryTextSeparately = fetchTextSeparately,
    };

    public static TheoryData<string, string, bool> Stages => new()
    {
        { "INTO #pm_qs_slice", "slice", false },
        { "INTO #pm_qs_interval", "interval", false },
        { "INTO #pm_qs_plan", "plan", false },
        { "INTO #pm_qs_query", "query", false },
        { "INTO #pm_qs_text", "text", false },
        { "FROM #pm_qs_slice AS qsrs", "final read", false },
        { "INTO #pm_qs_slice", "slice", true },
        { "INTO #pm_qs_query", "query", true },
        { "FROM #pm_qs_slice AS qsrs", "final read", true },
    };

    [Theory]
    [MemberData(nameof(Stages))]
    public void EveryLineOfAStagedStatement_NamesItsStage_InTheNormalAndTheRetryShape(string anchor, string stage, bool fetchTextSeparately)
    {
        var context = Context(fetchTextSeparately);
        foreach (var query in new[]
        {
            QueryStoreCollector.Instance.BuildPerItemQuery("Sales", context),
            QueryStoreCollector.Instance.BuildDivideByZeroTolerantPerItemQuery("Sales", context),
        })
        {
            var (first, last) = StatementLines(query.Text, anchor);
            for (var line = first; line <= last; line++)
            {
                Assert.Equal(stage, QueryStoreCollector.StageAtLine(query.Text, line));
            }
        }
    }

    [Fact]
    public void ALineBeforeTheFirstStagedStatement_IsSetup_AndAnErrorWithNoLine_NamesNoStage()
    {
        var query = QueryStoreCollector.Instance.BuildPerItemQuery("Sales", Context(false));

        Assert.Equal("setup", QueryStoreCollector.StageAtLine(query.Text, 1));
        Assert.Null(QueryStoreCollector.StageAtLine(query.Text, 0));
        Assert.Null(QueryStoreCollector.FailedStage(query.Text, [(8134, 0)]));
    }

    /// <summary>A line past the batch's last line is none of its lines (an error inside a procedure it calls), so it names no stage.</summary>
    [Fact]
    public void ALinePastTheBatchsEnd_NamesNoStage()
    {
        var query = QueryStoreCollector.Instance.BuildPerItemQuery("Sales", Context(false));

        Assert.Null(QueryStoreCollector.StageAtLine(query.Text, 9999));
        Assert.Null(QueryStoreCollector.FailedStage(query.Text, [(208, 9999)]));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheRetryShape_TurnsOffBothOptions_OnTheBatchsFirstLine_AndChangesOnlyTheSliceAverages(bool fetchTextSeparately)
    {
        const string normalDenominator = " * qsrs.count_executions) / NULLIF(SUM(qsrs.count_executions), 0)";
        var context = Context(fetchTextSeparately);
        var normal = QueryStoreCollector.Instance.BuildPerItemQuery("Sales", context);
        var retry = QueryStoreCollector.Instance.BuildDivideByZeroTolerantPerItemQuery("Sales", context);

        var normalLines = normal.Text.Split('\n');
        var retryLines = retry.Text.Split('\n');
        Assert.Equal(normalLines.Length, retryLines.Length);
        var changed = Enumerable.Range(0, normalLines.Length).Where(i => normalLines[i] != retryLines[i]).ToList();
        Assert.Equal(
            "    N'SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED; SET ANSI_WARNINGS OFF; SET ARITHABORT OFF;",
            retryLines[changed[0]].TrimEnd('\r'));

        /* Every other changed line is one slice average, and every slice average changed: the denominator counts only the
           executions of the slices whose average is not NULL. */
        var averages = Enumerable.Range(0, normalLines.Length).Where(i => normalLines[i].Contains(normalDenominator, StringComparison.Ordinal)).ToList();
        Assert.True(averages.Count >= 8, $"{averages.Count} slice averages");
        Assert.Equal(averages, changed.Skip(1));
        foreach (var i in averages)
        {
            var column = normalLines[i].Trim().Split(' ')[0];
            Assert.Equal(
                normalLines[i].Replace(
                    "NULLIF(SUM(qsrs.count_executions), 0)",
                    $"NULLIF(SUM(CASE WHEN qsrs.{column} IS NOT NULL THEN qsrs.count_executions END), 0)",
                    StringComparison.Ordinal),
                retryLines[i]);
        }

        Assert.Equal(normal.Parameters.Select(static p => p.Name), retry.Parameters.Select(static p => p.Name));
    }

    /// <summary>
    /// The first and last line, counted as SQL Server counts them inside the sp_executesql string, of the statement holding
    /// <paramref name="anchor"/>: from its SELECT line to the line before the next statement's SELECT (or the text's end).
    /// </summary>
    internal static (int First, int Last) StatementLines(string text, string anchor)
    {
        var lines = text.Split('\n');
        var bodyStart = Array.FindIndex(lines, static l => l.TrimStart().StartsWith("N'SET TRANSACTION", StringComparison.Ordinal));
        Assert.True(bodyStart >= 0);
        var at = Array.FindIndex(lines, l => l.StartsWith(anchor, StringComparison.Ordinal));
        Assert.True(at >= 0, anchor);
        var start = Array.FindLastIndex(lines, at, static l => l.StartsWith("SELECT /* PerformanceMonitorLite */", StringComparison.Ordinal));
        var next = Array.FindIndex(lines, at, static l => l.StartsWith("SELECT /* PerformanceMonitorLite */", StringComparison.Ordinal));
        var end = next < 0 ? lines.Length - 1 : next - 1;
        return (start - bodyStart + 1, end - bodyStart + 1);
    }

    /// <summary>The server's error <paramref name="number"/>, raised on the first line of the statement holding <paramref name="anchor"/>.</summary>
    internal static SqlException ErrorAt(int number, string text, string anchor) =>
        Create(number, StatementLines(text, anchor).First, number == QueryStoreCollector.DivideByZeroErrorNumber
            ? "Divide by zero error encountered."
            : "Invalid object name.");

    /// <summary>SqlException has no public constructor; this builds one with a line number through the driver's internals.</summary>
    internal static SqlException Create(int number, int lineNumber, string message)
    {
        const BindingFlags all = BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static;
        var errorCtor = typeof(SqlError).GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)
            .OrderByDescending(static c => c.GetParameters().Length).First();
        var ints = new Queue<object>(new object[] { number, lineNumber, -1, 0 });
        var bytes = new Queue<object>(new object[] { (byte)1, (byte)16, (byte)0, (byte)0 });
        var strings = new Queue<object>(new object[] { "server", message, "", "extra", "extra" });
        var args = errorCtor.GetParameters().Select(p =>
            p.ParameterType == typeof(int) ? ints.Dequeue()
            : p.ParameterType == typeof(byte) ? bytes.Dequeue()
            : p.ParameterType == typeof(string) ? strings.Dequeue()
            : p.ParameterType == typeof(uint) ? (object)0u
            : p.ParameterType == typeof(Exception) ? null!
            : p.HasDefaultValue ? p.DefaultValue! : throw new InvalidOperationException($"unmapped SqlError ctor parameter {p.ParameterType}")).ToArray();
        var error = errorCtor.Invoke(args);
        var collection = Activator.CreateInstance(typeof(SqlErrorCollection), true)!;
        typeof(SqlErrorCollection).GetMethod("Add", all, null, new[] { typeof(SqlError) }, null)!.Invoke(collection, new[] { error });
        var create = typeof(SqlException).GetMethods(all)
            .Where(static m => m.Name == "CreateException" && m.GetParameters().Length >= 2
                && m.GetParameters()[0].ParameterType == typeof(SqlErrorCollection)
                && m.GetParameters()[1].ParameterType == typeof(string))
            .OrderBy(static m => m.GetParameters().Length).First();
        var createArgs = create.GetParameters().Select((p, i) =>
            i == 0 ? collection
            : i == 1 ? "11.0"
            : p.ParameterType == typeof(Guid) ? Guid.Empty
            : p.HasDefaultValue ? p.DefaultValue! : null!).ToArray();
        var exception = (SqlException)create.Invoke(null, createArgs)!;
        Assert.Equal(number, exception.Number);
        Assert.Equal(lineNumber, exception.LineNumber);
        return exception;
    }
}
