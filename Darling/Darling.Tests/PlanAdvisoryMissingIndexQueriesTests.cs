/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Net;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14567: a missing-index suggestion keeps the statements that asked for it, and the MISSING_INDEX card names the measured cost
/// of the query that wants it.
/// </summary>
public sealed class PlanAdvisoryMissingIndexQueriesTests
{
    internal const string FirstHash = "0x00000000000000A1";
    internal const string SecondHash = "0x00000000000000B2";

    /// <summary>A one-statement plan of a query that wants an index on one column of <c>dbo.t</c>.</summary>
    internal static string Plan(string queryHash, string text, string column, double impact, string database = "db") =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + $"<StmtSimple StatementText=\"{WebUtility.HtmlEncode(text)}\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + $"QueryHash=\"{queryHash}\" QueryPlanHash=\"0x{queryHash[3..]}F\" StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\">"
        + "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + "<MissingIndexes><MissingIndexGroup Impact=\"" + impact.ToString(System.Globalization.CultureInfo.InvariantCulture) + "\">"
        + $"<MissingIndex Database=\"[{database}]\" Schema=\"[dbo]\" Table=\"[t]\"><ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[{column}]\" ColumnId=\"1\"/></ColumnGroup></MissingIndex>"
        + "</MissingIndexGroup></MissingIndexes>"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + $"<Object Database=\"[{database}]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    [Fact]
    public void Extract_TwoQueriesWantOneIndex_KeepsBothAndTheHighestImpact()
    {
        var details = PlanAdvisoryAggregator.Extract(
        [
            Plan(FirstHash, "SELECT first", "c", 40),
            Plan(SecondHash, "SELECT second", "c", 90),
            Plan(FirstHash, "SELECT first", "c", 40, database: "other"),
        ]);

        Assert.Equal(2, details.MissingIndexes.Count);
        Assert.Equal(2, PlanAdvisoryAggregator.Summarize(details).MissingIndexCount);

        var shared = Assert.Single(details.MissingIndexes, i => i.Index.Database == "db");
        Assert.Equal(90, shared.Index.Impact);
        Assert.Equal([SecondHash, FirstHash], shared.Statements.Select(s => s.QueryHash));
        Assert.Equal(["SELECT second", "SELECT first"], shared.Statements.Select(s => s.StatementText));

        var other = Assert.Single(details.MissingIndexes, i => i.Index.Database == "other");
        Assert.Equal(FirstHash, Assert.Single(other.Statements).QueryHash);
    }

    [Fact]
    public void Compose_StatesTheMeasuredCostOnlyWhenItWasRead()
    {
        AdviceBlock Compose(params (string Key, double Value)[] cost)
        {
            var metadata = new Dictionary<string, double> { ["index_count"] = 1, ["max_impact"] = 91.5 };
            foreach (var (key, value) in cost)
                metadata[key] = value;
            var fact = new Fact { Source = "queries", Key = "MISSING_INDEX", Value = 1, Metadata = metadata };
            return FactAdvice.Compose("MISSING_INDEX", new Dictionary<string, Fact> { [fact.Key] = fact })!;
        }

        var share = $"{40.8:0.#}%";
        var runs = $"{19092:N0}";
        var measured = Compose(
            ("query_cpu_ms", 5000), ("query_cpu_share", 0.408), ("query_runs", 19092), ("query_avg_cpu_ms", 12), ("query_avg_reads", 340));
        Assert.Contains(share, measured.Headline);
        Assert.Contains(runs, measured.Headline);
        Assert.StartsWith(FactAdvice.MissingIndexCaveat, measured.Investigation);
        var costAt = measured.Investigation.IndexOf(share, System.StringComparison.Ordinal);
        var estimateAt = measured.Investigation.IndexOf($"{91.5:0.#}%", System.StringComparison.Ordinal);
        Assert.True(costAt > 0 && estimateAt > costAt, "the measured cost comes before the optimizer's estimate");

        var plain = Compose();
        Assert.Contains($"{91.5:0.#}%", plain.Headline);
        Assert.DoesNotContain("CPU of all queries", plain.Headline + plain.Investigation + plain.Remediation);
        Assert.EndsWith(plain.Remediation, measured.Remediation);
        Assert.NotEqual(plain.Remediation, measured.Remediation);
    }
}
