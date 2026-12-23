/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12713, the object-name fixes PerformanceStudio made in #940: a name a plan quotes is unquoted once, so a
/// literal "]" ("]]" in the plan) and a "." inside brackets stay in the name, and the missing index and Eager Index Spool scripts
/// quote each name once with "]" doubled. The analyzer cuts the schema off an object name by the schema's
/// length, so a table whose name holds a dot is still the scan's own table.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class ShowPlanParserObjectNameTests
{
    private const string Header =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>";

    private const string Footer = "</Statements></Batch></BatchSequence></ShowPlanXML>";

    // The table is my ]table.x's in the schema odd.sch, with the columns a]b and c.d].
    private const string OddTable = "[my ]]table.x's]";

    private const string OddObject =
        "<Object Database=\"[odd]]db]\" Schema=\"[odd.sch]\" Table=\"" + OddTable + "\" Index=\"[ix]]1]\" Alias=\"[a]]l]\" />";

    private static string OddColumn(string column) =>
        "<ColumnReference Database=\"[odd]]db]\" Schema=\"[odd.sch]\" Table=\"" + OddTable + "\" Column=\"" + column + "\" />";

    private static string TableScan(string obj, string output = "", string predicate = "") =>
        "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"0.1\" " +
        "EstimateCPU=\"0.1\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"1\" TableCardinality=\"1000\" Parallel=\"0\" " +
        "EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        "<OutputList>" + output + "</OutputList>" +
        "<TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\">" +
        "<DefinedValues/>" + obj + predicate + "</TableScan></RelOp>";

    private static ParsedPlan ParsePlan(string relOp, string queryPlanStart = "", string statementStart = "") =>
        ShowPlanParser.Parse(
            Header +
            "<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\">" +
            statementStart +
            "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">" +
            queryPlanStart + relOp +
            "</QueryPlan></StmtSimple>" +
            Footer);

    private static PlanStatement Parse(string relOp, string queryPlanStart = "", string statementStart = "") =>
        ParsePlan(relOp, queryPlanStart, statementStart).Batches.Single().Statements.Single();

    // The statement's RootNode is the SELECT node, and the scan is its one child.
    private static PlanNode Scan(PlanStatement statement) => statement.RootNode!.Children.Single();

    private static bool FlagsNonSargable(string table, string predicateText)
    {
        var plan = ParsePlan(TableScan(
            "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"" + table + "\" IndexKind=\"Heap\" Storage=\"RowStore\"/>",
            predicate: "<Predicate><ScalarOperator ScalarString=\"" + predicateText + "\"/></Predicate>"));
        PlanAnalyzer.Analyze(plan);
        return plan.AllWarnings.Any(w => w.WarningType == "Non-SARGable Predicate");
    }

    // ---------------------------------------------------------------
    // Names read from the plan
    // ---------------------------------------------------------------

    [Fact]
    public void AnOperatorsObjectAndColumns_KeepTheBracketsThatArePartOfTheirNames()
    {
        var node = Scan(Parse(TableScan(OddObject, OddColumn("a]b") + OddColumn("select"))));

        Assert.Equal("odd]db", node.DatabaseName);
        Assert.Equal("odd.sch", node.SchemaName);
        Assert.Equal("odd.sch.my ]table.x's", node.ObjectName);
        Assert.Equal("odd]db.odd.sch.my ]table.x's.ix]1", node.FullObjectName);
        Assert.Equal("ix]1", node.IndexName);
        Assert.Equal("a]l", node.ObjectAlias);
        Assert.Equal("my ]table.x's.a]b, my ]table.x's.select", node.OutputColumns);
    }

    [Fact]
    public void ADotInsideBrackets_StaysInTheOneName()
    {
        var node = Scan(Parse(TableScan("<Object Schema=\"[a.b]\" Table=\"[c.d]\" Index=\"[e.f]\" />")));

        Assert.Equal("a.b", node.SchemaName);
        Assert.Equal("a.b.c.d", node.ObjectName);
        Assert.Equal("e.f", node.IndexName);
    }

    [Fact]
    public void AnAttributeThePlanLeavesOut_KeepsItsNullOrEmptyValue()
    {
        var statementStart =
            "<Dispatcher><ParameterSensitivePredicate LowBoundary=\"1\" HighBoundary=\"9\"><StatisticsInfo Table=\"[@t]\" />" +
            "</ParameterSensitivePredicate></Dispatcher>";
        var queryPlanStart =
            "<OptimizerStatsUsage><StatisticsInfo Table=\"[@t]\" /></OptimizerStatsUsage>" +
            "<MissingIndexes><MissingIndexGroup Impact=\"50\"><MissingIndex Table=\"[@t]\">" +
            "<ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[c]\" ColumnId=\"1\" /></ColumnGroup>" +
            "</MissingIndex></MissingIndexGroup></MissingIndexes>";

        var stmt = Parse(TableScan("<Object Table=\"[@t]\" />"), queryPlanStart, statementStart);

        var node = Scan(stmt);
        Assert.Null(node.DatabaseName);
        Assert.Null(node.SchemaName);
        Assert.Null(node.IndexName);
        Assert.Null(node.ObjectAlias);
        Assert.Null(node.ServerName);
        Assert.Equal("@t", node.ObjectName);

        var statistic = stmt.StatsUsage.Single();
        Assert.Null(statistic.DatabaseName);
        Assert.Null(statistic.SchemaName);
        Assert.Equal("", statistic.StatisticsName);
        Assert.Equal("@t", statistic.TableName);

        var predicateStatistic = stmt.Dispatcher!.ParameterSensitivePredicates.Single().Statistics.Single();
        Assert.Null(predicateStatistic.DatabaseName);
        Assert.Null(predicateStatistic.SchemaName);

        var index = stmt.MissingIndexes.Single();
        Assert.Equal("", index.Database);
        Assert.Equal("", index.Schema);
    }

    [Fact]
    public void StatisticsWarningsIndexedViewsAndFunctionNames_KeepTheirBrackets()
    {
        var statementStart =
            "<Dispatcher><ParameterSensitivePredicate LowBoundary=\"1\" HighBoundary=\"9\">" +
            "<StatisticsInfo Database=\"[odd]]db]\" Schema=\"[odd.sch]\" Table=\"" + OddTable + "\" Statistics=\"[st]]2]\" />" +
            "</ParameterSensitivePredicate></Dispatcher>";
        var queryPlanStart =
            "<OptimizerStatsUsage>" +
            "<StatisticsInfo Database=\"[odd]]db]\" Schema=\"[odd.sch]\" Table=\"" + OddTable + "\" Statistics=\"[st]]1]\" />" +
            "</OptimizerStatsUsage>" +
            "<UnmatchedIndexes><Parameterization>" +
            "<Object Schema=\"[odd.sch]\" Table=\"" + OddTable + "\" />" +
            "</Parameterization></UnmatchedIndexes><Warnings UnmatchedIndexes=\"true\" />" +
            "<IndexedViewInfo><Object Schema=\"[dbo]\" Table=\"[v]]1]\" /></IndexedViewInfo>";
        var functionCall =
            "<Predicate><ScalarOperator ScalarString=\"f()\">" +
            "<UserDefinedFunction FunctionName=\"[odd]]db].[dbo].[f]]n.x]\" /></ScalarOperator></Predicate>";

        var stmt = Parse(TableScan(OddObject, predicate: functionCall), queryPlanStart, statementStart);

        var statistic = stmt.StatsUsage.Single();
        Assert.Equal("st]1", statistic.StatisticsName);
        Assert.Equal("my ]table.x's", statistic.TableName);
        Assert.Equal("odd]db", statistic.DatabaseName);
        Assert.Equal("odd.sch", statistic.SchemaName);

        var predicateStatistic = stmt.Dispatcher!.ParameterSensitivePredicates.Single().Statistics.Single();
        Assert.Equal("st]2", predicateStatistic.StatisticsName);
        Assert.Equal("my ]table.x's", predicateStatistic.TableName);

        Assert.Equal("dbo.v]1", Assert.Single(stmt.IndexedViews));
        Assert.Equal("odd]db.dbo.f]n.x", Assert.Single(Scan(stmt).ScalarUdfs).FunctionName);
        Assert.Contains(stmt.PlanWarnings, w =>
            w.WarningType == "Unmatched Indexes" && w.Message.EndsWith(": odd.sch.my ]table.x's"));
    }

    // ---------------------------------------------------------------
    // The missing index script
    // ---------------------------------------------------------------

    private static string MissingIndexes(string table, string equality, string inequality, string include) =>
        "<MissingIndexes><MissingIndexGroup Impact=\"90\">" +
        "<MissingIndex Database=\"[odd]]db]\" Schema=\"[odd.sch]\" Table=\"" + table + "\">" +
        "<ColumnGroup Usage=\"EQUALITY\"><Column Name=\"" + equality + "\" ColumnId=\"1\" /></ColumnGroup>" +
        "<ColumnGroup Usage=\"INEQUALITY\"><Column Name=\"" + inequality + "\" ColumnId=\"2\" /></ColumnGroup>" +
        "<ColumnGroup Usage=\"INCLUDE\"><Column Name=\"" + include + "\" ColumnId=\"3\" /></ColumnGroup>" +
        "</MissingIndex></MissingIndexGroup></MissingIndexes>";

    [Fact]
    public void TheMissingIndexScript_QuotesEachNameOnce_WithABracketDoubled()
    {
        var index = Assert.Single(Parse(
            TableScan(OddObject), MissingIndexes(OddTable, "[a]]b]", "[sel]", "[c.d]]]")).MissingIndexes);

        Assert.Equal("my ]table.x's", index.Table);
        Assert.Equal(new[] { "a]b" }, index.EqualityColumns);
        Assert.Equal(new[] { "c.d]" }, index.IncludeColumns);
        Assert.Equal(
            "CREATE NONCLUSTERED INDEX [my ]]table.x's_a]]b_sel]\n" +
            "ON [odd.sch].[my ]]table.x's] ([a]]b], [sel])\n" +
            "INCLUDE ([c.d]]]);",
            index.CreateStatement);
    }

    [Fact]
    public void TheMissingIndexScript_ForNamesWithoutABracket_QuotesThemAsItAlwaysHas()
    {
        var index = Assert.Single(Parse(
            TableScan(OddObject), MissingIndexes("[Orders]", "[CustomerId]", "[PlacedOn]", "[Total]")).MissingIndexes);

        Assert.Equal(
            "CREATE NONCLUSTERED INDEX [Orders_CustomerId_PlacedOn]\n" +
            "ON [odd.sch].[Orders] ([CustomerId], [PlacedOn])\n" +
            "INCLUDE ([Total]);",
            index.CreateStatement);
    }

    // ---------------------------------------------------------------
    // The Eager Index Spool script
    // ---------------------------------------------------------------

    // Showplan writes the Column attribute bare and the Schema and Table attributes bracketed.
    private static string EagerSpool(string schema, string table, string[] keys, string[] outputs)
    {
        string Column(string name) =>
            "<ColumnReference Schema=\"" + schema + "\" Table=\"" + table + "\" Column=\"" + name + "\" />";

        return
            "<RelOp NodeId=\"0\" PhysicalOp=\"Index Spool\" LogicalOp=\"Eager Spool\" EstimateRows=\"1\" EstimateIO=\"0.1\" " +
            "EstimateCPU=\"0.1\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"1\" Parallel=\"0\" " +
            "EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
            "<OutputList>" + string.Concat(outputs.Select(Column)) + "</OutputList>" +
            "<Spool><SeekPredicateNew><SeekKeys><Prefix ScanType=\"EQ\">" +
            "<RangeColumns>" + string.Concat(keys.Select(Column)) + "</RangeColumns>" +
            "<RangeExpressions><ScalarOperator ScalarString=\"x\" /></RangeExpressions>" +
            "</Prefix></SeekKeys></SeekPredicateNew></Spool></RelOp>";
    }

    [Fact]
    public void TheEagerSpoolScript_QuotesEachNameOnce_WithABracketDoubled()
    {
        var spool = EagerSpool(
            "[odd.sch]", OddTable, ["a]b", "k.2"], ["a]b", "k.2", "inc ]1.x"]);

        var node = Parse(spool).RootNode!.Children.Single();

        Assert.Equal(
            "CREATE INDEX [a]]b_k.2] ON [odd.sch].[my ]]table.x's] ([a]]b], [k.2]) INCLUDE ([inc ]]1.x]);",
            node.SuggestedIndex);
    }

    [Fact]
    public void TheEagerSpoolScript_ForATempTable_NamesTheTableWithoutItsPaddingAndSuffix()
    {
        var padded = "#tmp" + new string('_', 112) + "000000000A86";
        var spool = EagerSpool("[dbo]", "[" + padded + "]", ["k"], ["k"]);

        var node = Parse(spool).RootNode!.Children.Single();

        Assert.Equal("CREATE INDEX [k] ON [dbo].[#tmp] ([k]);", node.SuggestedIndex);
    }

    // ---------------------------------------------------------------
    // The analyzer matches a predicate's column to the scanned table by name
    // ---------------------------------------------------------------

    [Theory]
    [InlineData("[Order.Lines]", "Order.Lines")]
    [InlineData("[a]]b]", "a]b")]
    public void AWrappedColumnOfAnOddlyNamedTable_IsTheScansOwnColumn(string table, string unquoted)
    {
        Assert.True(FlagsNonSargable(table, "abs([db].[dbo]." + table + ".[c])=(1)"), unquoted);
    }

    [Fact]
    public void AWrappedColumnOfAnotherTable_WhoseNameIsTheEndOfTheScansName_IsNotTheScansColumn()
    {
        // The scan reads Order.Lines. A column of a table named Lines is another table's column.
        Assert.False(FlagsNonSargable("[Order.Lines]", "abs([db].[dbo].[Lines].[c])=(1)"));
    }
}
