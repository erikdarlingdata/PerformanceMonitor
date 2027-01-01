/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #7417: how the <c>PLAN_REGRESSION</c> read orders its candidates and what a candidate must have cost to be listed.
/// Darling (<c>PgFactCollector.QueryPerf</c>) and Lite (<c>DuckDbFactCollector.QueryPerf</c>) build their SQL from these members.
/// <para>The ranking key is the CPU the regression lost: the per-execution difference between the latest and the best plan,
/// times the latest plan's executions in the window. The factor breaks ties.</para>
/// </summary>
public static class PlanRegressionRanking
{
    /// <summary>The fewest CPU microseconds a regression must have lost in the window to be listed: 10 CPU-seconds, applied to the
    /// part of the latest plan's total CPU that the regression added. CPU path only, see <see cref="LostCpuFloorSql"/>.</summary>
    public static long MinimumLostCpuMicroseconds { get; } =
        long.Parse(MinimumLostCpuMicrosecondsSql, System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The same floor as SQL text: a <c>const string</c> so the two products' const SQL can splice it in. It is the
    /// one place the number is written, and <see cref="MinimumLostCpuMicroseconds"/> parses it.</summary>
    public const string MinimumLostCpuMicrosecondsSql = "10000000";

    /// <summary>The CPU a regression lost in the window, in microseconds: the per-execution difference times the latest
    /// plan's executions. The SQL computes the same expression as <c>lost_cpu_us</c>; this is the form a caller or
    /// test holding the figures uses.</summary>
    public static double LostCpuMicroseconds(double latestCpuPerExec, double bestCpuPerExec, double latestExecutions) =>
        (latestCpuPerExec - bestCpuPerExec) * latestExecutions;

    /// <summary>The SQL expression for <c>lost_cpu_us</c>, over the <c>l</c> (latest plan) and <c>b</c> (best plan) aliases
    /// every one of the four reads uses: the fact reads and the drill-down reads in both products. The drill-down must
    /// rank its rows the way the fact does, or the force statement (built from the drill-down's rows) would not lead with
    /// the fact's lead offender.</summary>
    public const string LostCpuExpressionSql = "(l.cpu_per_exec - b.cpu_per_exec) * l.execs";

    /// <summary>The floor as a WHERE condition over the <c>compared</c> or <c>scored</c> CTE's columns. A duration-path row
    /// (duration 4x with CPU 1.25x to 2x) got slower through waits, so its CPU loss is small by construction and a floor would
    /// drop the rows that path keeps. Those rows keep only the latest plan's 10 CPU-seconds bar.</summary>
    public const string LostCpuFloorSql =
        "(lost_cpu_us >= " + MinimumLostCpuMicrosecondsSql + " OR latest_cpu / NULLIF(best_cpu, 0) < 2)";

    /// <summary>The condition that a query's latest plan ran in the analysed window, over the <c>latest_last_exec</c> column of the reads.
    /// <paramref name="windowStart"/> is the SQL timestamp the analysed window starts at.</summary>
    public static string LatestStillRunsSql(string windowStart) => $"latest_last_exec >= {windowStart}";

    /// <summary>The same condition for a read that binds only <paramref name="comparisonStart"/>, the SQL timestamp
    /// <paramref name="comparisonDays"/> days before the analysed window's start.</summary>
    public static string LatestStillRunsSql(string comparisonStart, int comparisonDays) =>
        LatestStillRunsSql(string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{comparisonStart} + INTERVAL '{comparisonDays} days'"));

    /// <summary>The ORDER BY of all four reads: the CPU lost first, the factor to break ties. The first row leads the card
    /// and the first force target.</summary>
    public const string OrderBySql = "lost_cpu_us DESC, regression_factor DESC";

    /// <summary>#13742: names the largest factor of the kept rows in the fact when it belongs to another query than the lead (the first row).
    /// A query is its database and id, so the lead's own second statement or replica names nothing.</summary>
    public static void AddLargestOtherFactor(
        Fact fact,
        System.Collections.Generic.IEnumerable<(string DatabaseName, long QueryId, double Factor)> rankedRows)
    {
        (string DatabaseName, long QueryId, double Factor)? lead = null, largest = null;
        foreach (var row in rankedRows)
        {
            lead ??= row;
            if (largest is null || row.Factor > largest.Value.Factor)
                largest = row;
        }

        if (lead is not { } first || largest is not { } top || (top.DatabaseName == first.DatabaseName && top.QueryId == first.QueryId))
            return;
        fact.Metadata["largest_regression_factor"] = top.Factor;
        fact.Metadata["largest_factor_query_id"] = top.QueryId;
        fact.LargestFactorDatabase = top.DatabaseName;
    }
}
