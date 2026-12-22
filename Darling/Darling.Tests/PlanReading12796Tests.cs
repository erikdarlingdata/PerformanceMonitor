/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #12796 points 5 to 11. The fixtures were captured on SQL Server 2022, except the two forms it does not write
/// (the 2005 SeekPredicate and StmtReceive), which are cut from its plans.
/// </summary>
public sealed class PlanReading12796Tests
{
    private static ParsedPlan Load(string name) =>
        ShowPlanParser.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "PlanReading", name + ".sqlplan")));

    private static PlanStatement FirstStatement(ParsedPlan plan) => plan.Batches.SelectMany(b => b.Statements).First();

    private static PlanNode Node(PlanNode root, int id) => Find(root, id) ?? throw new InvalidOperationException($"No node {id}.");

    private static PlanNode? Find(PlanNode node, int id) =>
        node.NodeId == id ? node : node.Children.Select(c => Find(c, id)).FirstOrDefault(c => c != null);

    [Fact]
    public void AColumnstoreScanReadsItsSegmentCounts()
    {
        var scan = Node(FirstStatement(Load("columnstore_segments_plan")).RootNode!, 3);

        Assert.Equal(1, scan.ActualSegmentReads);
        Assert.Equal(2, scan.ActualSegmentSkips);
    }

    [Theory]
    [InlineData("seek_is_not_null_plan", "h2_seek.col IS NOT NULL")]
    [InlineData("seek_equality_and_is_not_null_plan", "h2_seek.b = (5), h2_seek.col IS NOT NULL")]
    [InlineData("seek_predicate_2005_form_plan", "h2_seek.b = (5), h2_seek.col > (10), h2_seek.col <= (5000)")]
    public void ASeekShowsItsWholeSeekPredicate(string planName, string expected)
    {
        Assert.Equal(expected, Node(FirstStatement(Load(planName)).RootNode!, 0).SeekPredicates);
    }

    [Theory]
    [InlineData("#orders_20240101", "#orders_20240101")]
    [InlineData("##global_________________________000000000012", "##global_________________________000000000012")]
    [InlineData("#shortened____________________000000000012", "#shortened")]
    public void OnlyTheServersPaddedTempNameIsCut(string name, string expected)
    {
        Assert.Equal(expected, ShowPlanParser.CleanTempTableName(name));
    }

    [Fact]
    public void ATempTableNamedWithADateKeepsItsName()
    {
        var statement = FirstStatement(Load("temp_table_dated_name_plan"));

        Assert.Equal("#h2_orders_20240101", Assert.Single(statement.StatsUsage).TableName);
    }

    [Fact]
    public void TheUnmatchedIndexWarningNamesTheFilteredIndex()
    {
        var warnings = Load("unmatched_filtered_index_plan").Batches.SelectMany(b => b.Statements).SelectMany(s => s.PlanWarnings);

        var warning = Assert.Single(warnings, w => w.WarningType == "Unmatched Indexes");
        Assert.Equal("Indexes could not be matched due to parameterization: TestDb.dbo.h2_seek.h2_ix_seek_filtered", warning.Message);
    }

    [Fact]
    public void ASingleRowInsertCountsItsNonclusteredIndexes()
    {
        var insert = Node(FirstStatement(Load("insert_values_nc_indexes_plan")).RootNode!, 0);

        Assert.Equal(2, insert.NonClusteredIndexCount);
        Assert.Equal(["h2_ix_ins_a", "h2_ix_ins_b"], insert.NonClusteredIndexNames);
    }

    [Fact]
    public void EveryOperationOfAReceiveIsRead()
    {
        var statements = Load("receive_plan").Batches.SelectMany(b => b.Statements).ToList();

        Assert.Equal(2, statements.Count);
        Assert.All(statements, s => Assert.Equal("RECEIVE MSG", s.StatementType));
        Assert.Equal("Clustered Index Seek", statements[0].RootNode!.Children.Single().PhysicalOp);
        Assert.Equal("Clustered Index Delete", statements[1].RootNode!.Children.Single().PhysicalOp);
    }
}
