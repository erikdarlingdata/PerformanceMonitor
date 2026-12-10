/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Resources;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10143, the plan analysis fixes PerformanceStudio made in #747: the Nested Loops inner-side check (rule 41) reads a count
/// of one as singular and prints a ratio under 0.01 as a non-zero figure, a Key Lookup or RID Lookup node ends with an icon the
/// Ui resources hold, and a warning's message no longer opens with its own warning type, because the plan viewer's tooltip
/// prints "{WarningType}: {Message}". The same file compiles into Darling.Tests and Lite.Tests, so both apps run each case
/// against the shared PlanAnalysis library and the shared plan viewer control.
/// </summary>
public sealed class PlanAnalysisParity10143Tests
{
    private const string Rule41Type = "Nested Loops Inner Executions";
    private const string Outer5 = "NodeId=\"5\" PhysicalOp=\"Index Seek\" LogicalOp=\"Index Seek\"";
    private const string Rebinds398 = "EstimateRebinds=\"398\"";

    private static readonly (string Old, string New) Join3NoRebinds = (
        "EstimateRebinds=\"99\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><NestedLoops Optimized=\"false\">",
        "EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><NestedLoops Optimized=\"false\">");

    private static string Rule41Message(ParsedPlan plan) =>
        Assert.Single(CappedCostPlans.WarningsOfType(plan, Rule41Type)).Message;

    // ---- Rule 41 text -----------------------------------------------------------------------------

    [Fact]
    public void Rule41_ACountOfOne_ReadsSingular()
    {
        // The join runs once (node 3 has no rebinds) and the inner is estimated at one run: 2 rows expected, ratio 0.50.
        var message = Rule41Message(CappedCostPlans.Variant(Join3NoRebinds, (Rebinds398, "EstimateRebinds=\"0\"")));

        Assert.Contains("estimated at 1 execution,", message);
        Assert.Contains("(2.0 rows × 1 join execution)", message);
        Assert.Contains("ratio 0.50", message);
        Assert.DoesNotContain("1 executions", message);
        Assert.DoesNotContain("1 join executions", message);
    }

    [Fact]
    public void Rule41_ACountOtherThanOne_KeepsThePlural()
    {
        var message = Rule41Message(CappedCostPlans.Variant());

        Assert.Contains("estimated at 399 executions,", message);
        Assert.Contains("(2.0 rows × 100 join executions)", message);
        Assert.Contains("ratio 2.00.", message);
    }

    [Fact]
    public void Rule41_ARatioBelowOneHundredth_IsNotPrintedAsZero()
    {
        // One inner execution against 200 expected: ratio 0.005, which N2 prints as "0.01" or "0.00".
        var small = CappedCostPlans.Variant((Rebinds398, "EstimateRebinds=\"0\""));
        Assert.Contains("ratio 0.005.", Rule41Message(small));

        // 12 inner executions against 1000 rows on each of 100 join executions: ratio 0.00012.
        var tiny = CappedCostPlans.Variant(
            (Outer5 + " EstimateRows=\"2\"", Outer5 + " EstimateRows=\"1000\""),
            (Rebinds398, "EstimateRebinds=\"11\""));
        Assert.Contains("ratio 0.00012.", Rule41Message(tiny));
    }

    [Fact]
    public void Rule41_ATinyRatio_IsWrittenInTheInvariantCultureOnAGermanDesktop()
    {
        var previous = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = new CultureInfo("de-DE");
            var tiny = CappedCostPlans.Variant(
                (Outer5 + " EstimateRows=\"2\"", Outer5 + " EstimateRows=\"1000\""),
                (Rebinds398, "EstimateRebinds=\"11\""));

            Assert.Contains("ratio 0.00012.", Rule41Message(tiny));
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    // ---- Lookup icons -----------------------------------------------------------------------------

    private static string OriginPlanText(string fileName) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", fileName))
            .Replace("encoding=\"utf-16\"", "encoding=\"utf-8\"", StringComparison.Ordinal);

    private const string KeyLookupObject = "Index=\"[PK_Users_Id]\" Alias=\"[u]\" TableReferenceId=\"-1\" IndexKind=\"Clustered\"";

    private static ParsedPlan KeyLookupPlan() => CappedCostPlans.Analyzed(OriginPlanText("key_lookup_plan.sqlplan"));

    private static ParsedPlan HeapLookupPlan()
    {
        var text = OriginPlanText("key_lookup_plan.sqlplan");
        Assert.Contains(KeyLookupObject, text, StringComparison.Ordinal);
        return CappedCostPlans.Analyzed(text.Replace(KeyLookupObject, KeyLookupObject.Replace("Clustered", "Heap", StringComparison.Ordinal), StringComparison.Ordinal));
    }

    private static PlanNode LookupNode(ParsedPlan plan) =>
        CappedCostPlans.AllNodes(CappedCostPlans.FirstStatement(plan).RootNode!).Single(n => n.Lookup);

    /// <summary>The PNG names the Ui assembly carries under Resources/PlanIcons, read from the compiled resource set the control loads them from.</summary>
    private static HashSet<string> UiIconNames()
    {
        var assembly = typeof(PlanViewerControl).Assembly;
        using var stream = assembly.GetManifestResourceStream(assembly.GetName().Name + ".g.resources");
        Assert.NotNull(stream);
        using var reader = new ResourceReader(stream!);
        const string prefix = "resources/planicons/";
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (DictionaryEntry entry in reader)
        {
            var key = (string)entry.Key;
            if (key.StartsWith(prefix, StringComparison.OrdinalIgnoreCase) && key.EndsWith(".png", StringComparison.OrdinalIgnoreCase))
                names.Add(key[prefix.Length..^".png".Length]);
        }

        return names;
    }

    [Fact]
    public void AKeyLookupNode_EndsWithTheBookmarkLookupIcon_AndThatIconExists()
    {
        var node = LookupNode(KeyLookupPlan());

        Assert.Equal("Key Lookup (Clustered)", node.PhysicalOp);
        Assert.Equal("bookmark_lookup", node.IconName);
        Assert.True(UiIconNames().Contains(node.IconName), $"'{node.IconName}' has no png under Resources/PlanIcons.");
    }

    [Fact]
    public void ARidLookupNode_EndsWithTheRidLookupIcon_AndThatIconExists()
    {
        var node = LookupNode(HeapLookupPlan());

        Assert.Equal("RID Lookup (Heap)", node.PhysicalOp);
        Assert.Equal("rid_lookup", node.IconName);
        Assert.True(UiIconNames().Contains(node.IconName), $"'{node.IconName}' has no png under Resources/PlanIcons.");
    }

    [Fact]
    public void EveryNodeOfEveryFixturePlan_NamesAnIconTheUiResourcesHold()
    {
        var icons = UiIconNames();
        Assert.NotEmpty(icons);
        var files = Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans"), "*.sqlplan");
        Assert.NotEmpty(files);

        var missing = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var file in files)
        {
            var plan = ShowPlanParser.Parse(OriginPlanText(Path.GetFileName(file)));
            foreach (var statement in PlanStatements.EnumerateAll(plan))
            {
                if (statement.RootNode == null)
                    continue;
                foreach (var node in CappedCostPlans.AllNodes(statement.RootNode))
                {
                    if (!icons.Contains(node.IconName))
                        missing.Add($"'{node.IconName}' ({node.PhysicalOp}) in {Path.GetFileName(file)}");
                }
            }
        }

        Assert.True(missing.Count == 0, "Nodes name an icon with no png:" + Environment.NewLine + string.Join(Environment.NewLine, missing));
    }

    // ---- Messages that repeat their type ----------------------------------------------------------

    [Fact]
    public void AKeyLookupWarning_DoesNotOpenWithItsOwnType()
    {
        var warning = Assert.Single(LookupNode(KeyLookupPlan()).Warnings, w => w.WarningType == "Key Lookup");

        Assert.StartsWith("SQL Server found rows via a nonclustered index", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ARidLookupWarning_DoesNotOpenWithItsOwnType()
    {
        var warning = Assert.Single(LookupNode(HeapLookupPlan()).Warnings, w => w.WarningType == "RID Lookup");

        Assert.StartsWith("This table is a heap (no clustered index).", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryFixturePlan_WarningMessagesDoNotRepeatTheirType()
    {
        var offenders = new List<string>();
        var files = Directory.GetFiles(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans"), "*.sqlplan");
        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            var plan = CappedCostPlans.Analyzed(OriginPlanText(Path.GetFileName(file)));
            foreach (var warning in plan.AllWarnings)
            {
                if (!string.IsNullOrEmpty(warning.WarningType)
                    && warning.Message.StartsWith(warning.WarningType + ":", StringComparison.OrdinalIgnoreCase))
                    offenders.Add($"{Path.GetFileName(file)}: {warning.WarningType}: {warning.Message}");
            }
        }

        Assert.True(offenders.Count == 0, string.Join(Environment.NewLine, offenders));
    }

    private const string PlanHead =
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">" +
        "<BatchSequence><Batch><Statements>";

    private const string PlanTail = "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private static string TableScan(int nodeId) =>
        $"<RelOp NodeId=\"{nodeId}\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0\" AvgRowSize=\"9\" " +
        "EstimatedTotalSubtreeCost=\"1\" TableCardinality=\"1\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        "<OutputList/><TableScan Storage=\"RowStore\"><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" Storage=\"RowStore\"/></TableScan></RelOp>";

    /// <summary>A Merge Join marked many-to-many over two scans, with or without runtime counters carrying one logical read.</summary>
    private static string ManyToManyMergeXml(bool actual) =>
        PlanHead +
        "<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\">" +
        "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Merge Join\" LogicalOp=\"Inner Join\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0\" AvgRowSize=\"9\" " +
        "EstimatedTotalSubtreeCost=\"1\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        "<OutputList/>" +
        (actual ? "<RunTimeInformation><RunTimeCountersPerThread Thread=\"0\" ActualRows=\"1\" ActualExecutions=\"1\" ActualLogicalReads=\"1\"/></RunTimeInformation>" : string.Empty) +
        "<Merge ManyToMany=\"1\">" + TableScan(1) + TableScan(2) + "</Merge>" +
        "</RelOp></QueryPlan></StmtSimple>" +
        PlanTail;

    [Fact]
    public void AManyToManyMergeJoinWarning_DoesNotOpenWithItsOwnType()
    {
        var plan = CappedCostPlans.Analyzed(ManyToManyMergeXml(actual: false));

        var warning = Assert.Single(CappedCostPlans.WarningsOfType(plan, "Many-to-Many Merge Join"));
        Assert.StartsWith("SQL Server will create a worktable in TempDB because both sides have duplicate values", warning.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AManyToManyMergeJoinWarning_WithActualReads_DoesNotOpenWithItsOwnType()
    {
        var plan = CappedCostPlans.Analyzed(ManyToManyMergeXml(actual: true));

        var warning = Assert.Single(CappedCostPlans.WarningsOfType(plan, "Many-to-Many Merge Join"));
        Assert.StartsWith("SQL Server created a worktable in TempDB (1 logical read) because both sides have duplicate values", warning.Message, StringComparison.Ordinal);
    }

    private const string UserFunctionXml =
        PlanHead +
        "<StmtSimple StatementText=\"SELECT a FROM dbo.MyTvf(1)\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\">" +
        "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Table-valued function\" LogicalOp=\"Table-valued function\" EstimateRows=\"100\" EstimateIO=\"0\" EstimateCPU=\"0\" AvgRowSize=\"9\" " +
        "EstimatedTotalSubtreeCost=\"1\" TableCardinality=\"0\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        "<OutputList/><TableValuedFunction><DefinedValues/><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[MyTvf]\"/></TableValuedFunction>" +
        "</RelOp></QueryPlan></StmtSimple>" +
        PlanTail;

    [Fact]
    public void ATableValuedFunctionWarning_OpensWithTheFunctionName_NotItsType()
    {
        var plan = CappedCostPlans.Analyzed(UserFunctionXml);
        var node = CappedCostPlans.AllNodes(CappedCostPlans.FirstStatement(plan).RootNode!).Single(n => n.LogicalOp == "Table-valued function");

        var warning = Assert.Single(node.Warnings, w => w.WarningType == "Table-Valued Function");
        var functionName = node.ObjectName ?? node.PhysicalOp;
        Assert.StartsWith(functionName + ". Multi-statement TVFs have no statistics", warning.Message, StringComparison.Ordinal);
    }

    private static string ExchangeSpillXml(long writes) =>
        PlanHead +
        "<StmtSimple StatementText=\"SELECT c FROM dbo.t\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\">" +
        "<QueryPlan DegreeOfParallelism=\"4\" CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Parallelism\" LogicalOp=\"Gather Streams\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0\" AvgRowSize=\"9\" " +
        "EstimatedTotalSubtreeCost=\"1\" Parallel=\"true\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        $"<OutputList/><Warnings><ExchangeSpillDetails WritesToTempDb=\"{writes}\"/></Warnings><Parallelism>" + TableScan(1) + "</Parallelism>" +
        "</RelOp></QueryPlan></StmtSimple>" +
        PlanTail;

    [Theory]
    [InlineData(1L, "1 write to TempDB. The parallel exchange operator ran out of memory buffers")]
    [InlineData(4L, "4 writes to TempDB. The parallel exchange operator ran out of memory buffers")]
    public void AnExchangeSpillWarning_OpensWithItsCount_NotItsType(long writes, string expectedStart)
    {
        var plan = ShowPlanParser.Parse(ExchangeSpillXml(writes));
        Assert.Null(plan.ParseError);
        var statement = PlanStatements.EnumerateAll(plan).Single();
        var warnings = statement.PlanWarnings.Concat(CappedCostPlans.AllNodes(statement.RootNode!).SelectMany(n => n.Warnings));

        var warning = Assert.Single(warnings, w => w.WarningType == "Exchange Spill");
        Assert.StartsWith(expectedStart, warning.Message, StringComparison.Ordinal);
    }

    // ---- The rendered tooltip ---------------------------------------------------------------------

    private static List<string> TooltipWarningLines(PlanNode node) => StaTestThread.Run(() =>
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var control = new PlanViewerControl();
        var build = typeof(PlanViewerControl).GetMethod("BuildNodeTooltip", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
        Assert.True(build is not null, "PlanViewerControl.BuildNodeTooltip no longer exists under that name - this test's reflection anchor moved.");
        var tip = (ToolTip)build!.Invoke(control, new object?[] { node, null })!;
        return ((StackPanel)tip.Content).Children.OfType<TextBlock>()
            .Where(t => t.Text.StartsWith('⚠'))
            .Select(t => t.Text)
            .ToList();
    });

    [Fact]
    public void AKeyLookupTooltip_NamesTheTypeOnce()
    {
        var lines = TooltipWarningLines(LookupNode(KeyLookupPlan()));

        var line = Assert.Single(lines, l => l.Contains("Key Lookup", StringComparison.Ordinal));
        Assert.StartsWith("⚠ Key Lookup: SQL Server found rows via a nonclustered index", line, StringComparison.Ordinal);
        Assert.DoesNotContain("Key Lookup: Key Lookup", line, StringComparison.Ordinal);
    }

    [Fact]
    public void ARidLookupTooltip_NamesTheTypeOnce()
    {
        var lines = TooltipWarningLines(LookupNode(HeapLookupPlan()));

        var line = Assert.Single(lines, l => l.Contains("RID Lookup", StringComparison.Ordinal));
        Assert.StartsWith("⚠ RID Lookup: This table is a heap (no clustered index).", line, StringComparison.Ordinal);
        Assert.DoesNotContain("RID Lookup: RID Lookup", line, StringComparison.Ordinal);
    }
}
