/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

public sealed partial class QueryStoreCollector
{
    /// <summary>SQL Server's divide by zero error (#10800).</summary>
    public const int DivideByZeroErrorNumber = 8134;

    /// <summary>The <see cref="Exception.Data"/> key a runner stamps the failed stage under (#10800).</summary>
    public const string FailedStageDataKey = "PerformanceMonitor.QueryStoreFailedStage";

    /* The batch's first statement. In the per-database form it opens the sp_executesql string, and SQL Server numbers the lines of an
       error raised inside that string from this line. */
    private const string FirstStatement = "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;";

    /* Every staged statement and the shipping SELECT start with this, at the start of a line. */
    private const string StatementStart = "SELECT /* PerformanceMonitorLite */";

    /// <summary>
    /// #10800: the per-database read in the shape that lets a divide by zero raised inside a Query Store view read as NULL. It is
    /// <see cref="BuildPerItemQuery"/> with <c>SET ANSI_WARNINGS OFF</c> and <c>SET ARITHABORT OFF</c> on the batch's first line,
    /// and each slice average in its retry form (<see cref="WeightedAverage"/>), each on the line it holds in the normal shape, so
    /// no line moves and <see cref="StageAtLine"/> reads it as it reads the normal shape. Both settings apply inside the nested
    /// sp_executesql only, and SQL Server restores them when that call returns, so the connection is left as it was. A runner sends
    /// this once, after the normal read failed with <see cref="DivideByZeroErrorNumber"/>. A slice average Query Store could not
    /// compute then reads as NULL, and the interval's average is the weighted mean of the slices it could compute, their
    /// executions only in the denominator. An interval with no computable slice reads NULL, which the row reader takes as 0.
    /// </summary>
    public CollectorQuery BuildDivideByZeroTolerantPerItemQuery(string item, CollectorContext context)
    {
        var shaped = BuildPerItemQueryInShape(item, context, divideByZeroTolerant: true);
        var at = shaped.Text.IndexOf(FirstStatement, StringComparison.Ordinal);
        if (at < 0)
        {
            throw new InvalidOperationException("The query_store per-database batch has no first statement to set the retry options on.");
        }

        var text = shaped.Text.Insert(at + FirstStatement.Length, " SET ANSI_WARNINGS OFF; SET ARITHABORT OFF;");
        return new CollectorQuery(text, shaped.Parameters);
    }

    /// <summary>
    /// #10800: which stage of the query_store batch holds <paramref name="lineNumber"/>, the line SQL Server reported an error on:
    /// "slice", "interval", "plan", "query", "text", "final read", or "setup" for the lines before the first staged statement.
    /// Null when the error carries no line (0). <paramref name="commandText"/> is the text that ran. For the per-database form the
    /// line counts from the sp_executesql string's first line, for the direct form from the text's first line. Each stage runs from
    /// its statement's first line to the next statement's, so its temp table's index belongs to it.
    /// </summary>
    public static string? StageAtLine(string commandText, int lineNumber)
    {
        if (lineNumber <= 0)
        {
            return null;
        }

        var lines = commandText.Split('\n');
        var bodyStart = 0;
        for (var i = 0; i < lines.Length; i++)
        {
            if (lines[i].TrimStart().StartsWith("N'" + FirstStatement, StringComparison.Ordinal))
            {
                bodyStart = i;
                break;
            }
        }

        var target = bodyStart + lineNumber - 1;
        if (target >= lines.Length)
        {
            /* A line past the batch's end is not one of its lines (an error raised inside a procedure the batch calls). */
            return null;
        }

        var stage = "setup";
        for (var i = 0; i < lines.Length && i <= target; i++)
        {
            if (lines[i].StartsWith(StatementStart, StringComparison.Ordinal))
            {
                stage = StageOfStatement(lines, i);
            }
        }

        return stage;
    }

    /// <summary>
    /// #10800: the stage named by the first error in <paramref name="errors"/> (number and line, in the order the server sent them)
    /// that carries a line, or null when none does.
    /// </summary>
    public static string? FailedStage(string commandText, IEnumerable<(int Number, int LineNumber)> errors)
    {
        foreach (var (_, lineNumber) in errors)
        {
            if (StageAtLine(commandText, lineNumber) is string stage)
            {
                return stage;
            }
        }

        return null;
    }

    /* A staged statement writes INTO its temp table before its FROM; the shipping SELECT has no INTO. */
    private static string StageOfStatement(string[] lines, int start)
    {
        for (var j = start + 1; j < lines.Length; j++)
        {
            var line = lines[j].TrimEnd('\r');
            if (line.StartsWith("INTO #pm_qs_", StringComparison.Ordinal))
            {
                return line["INTO #pm_qs_".Length..].Trim();
            }

            if (line.StartsWith("FROM ", StringComparison.Ordinal))
            {
                return "final read";
            }
        }

        return "final read";
    }
}
