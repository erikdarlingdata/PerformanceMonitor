/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>#12798: the plan viewer's Parameters card, size and time units, and minimap branch areas.</summary>
public sealed class PlanViewerIssue12798Tests
{
    private static readonly IReadOnlyList<PlanParameter> NoParameters = new List<PlanParameter>();

    private static List<string> Notes(string text, params PlanParameter[] parameters) =>
        ParameterCard.Annotations(
                parameters, text, PlanAnalyzer.MaskCommentsAndLiterals(text),
                ParameterCard.FindUnresolvedVariables(text, parameters))
            .Select(a => a.Text).ToList();

    private static PlanParameter Parameter(string name, string? compiled = null) =>
        new() { Name = name, DataType = "int", CompiledValue = compiled };

    [Fact]
    public void OptimizeForUnknownOnTheOnlyParameter_IsGivenAsTheReason()
    {
        Assert.Equal(
            ["OPTIMIZE FOR UNKNOWN on @p: optimizer used average density estimates instead of a sniffed value"],
            Notes("SELECT c FROM t WHERE a = @p OPTION (OPTIMIZE FOR (@p UNKNOWN))", Parameter("@p")));
    }

    [Fact]
    public void AParameterTheHintDoesNotName_StillSaysItsValueWasNotCaptured()
    {
        var notes = Notes(
            "SELECT c FROM t WHERE a = @p AND b = @q OPTION (OPTIMIZE FOR (@p UNKNOWN, @q = 4))",
            Parameter("@p"), Parameter("@q"));

        Assert.Equal(2, notes.Count);
        Assert.StartsWith("OPTIMIZE FOR UNKNOWN on @p:", notes[0]);
        Assert.StartsWith("Parameter values not captured", notes[1]);
    }

    [Fact]
    public void APlanWithNoParameterList_StillNamesAVariableTheHintDoesNot()
    {
        var notes = Notes("SELECT c FROM t WHERE a = @p AND b = @q OPTION (OPTIMIZE FOR (@p UNKNOWN))");

        Assert.Equal(2, notes.Count);
        Assert.StartsWith("OPTIMIZE FOR UNKNOWN on @p:", notes[0]);
        Assert.StartsWith("Local variables detected (@q):", notes[1]);
    }

    [Theory]
    [InlineData("OPTIMIZE FOR (@p UNKNOWN)", "?")]
    [InlineData("OPTIMIZE FOR UNKNOWN", "UNKNOWN")]
    public void ACompiledCellTheHintCovers_SaysUnknown(string hint, string otherCell)
    {
        var text = $"SELECT c FROM t WHERE a = @p AND b = @q OPTION ({hint})";
        PlanParameter[] parameters = [Parameter("@p"), Parameter("@q")];
        var given = ParameterCard.ParametersGivenUnknown(parameters, text, PlanAnalyzer.MaskCommentsAndLiterals(text));

        var hinted = ParameterCard.Row(parameters[0], allCompiledNull: false, given.Contains("@p"));
        var other = ParameterCard.Row(parameters[1], allCompiledNull: false, given.Contains("@q"));

        Assert.Equal(("UNKNOWN", false), (hinted.CompiledText, hinted.CompiledIsMissing));
        Assert.Equal((otherCell, otherCell == "?"), (other.CompiledText, other.CompiledIsMissing));
    }

    [Fact]
    public void AHintedParameter_KeepsTheCompiledColumn()
    {
        var text = "SELECT c FROM t WHERE a = @p OPTION (OPTIMIZE FOR (@p UNKNOWN))";
        PlanParameter[] parameters = [new() { Name = "@p", DataType = "int", RuntimeValue = "1" }];
        var given = ParameterCard.ParametersGivenUnknown(parameters, text, PlanAnalyzer.MaskCommentsAndLiterals(text));

        var columns = ParameterCard.Columns(parameters, given);

        Assert.True(columns.ShowCompiled);
        Assert.Equal("Compiled", columns.CompiledHeaderText);
    }

    [Theory]
    [InlineData("SELECT 1 OPTION (OPTIMIZE FOR (@p UNKNOWN, @q = 'UNKNOWN', @r UNKNOWN))", "@p,@r")]
    [InlineData("SELECT 1 OPTION (RECOMPILE, OPTIMIZE /* (@z UNKNOWN) */ FOR\n(@p\tunknown))", "@p")]
    [InlineData("SELECT 'OPTIMIZE FOR (@p UNKNOWN)' -- OPTIMIZE FOR (@p UNKNOWN)", "")]
    [InlineData("SELECT 1 OPTION (OPTIMIZE FOR UNKNOWN)", "")]
    [InlineData("SELECT 1 OPTION (OPTIMIZE FOR (@p UNKNOWN, @q", "@p")]
    public void TheNamesAnOptimizeForListGivesUnknown(string text, string expected) =>
        Assert.Equal(expected, string.Join(",", VariableReferenceScanner.OptimizeForUnknownNames(text)));

    [Theory]
    [InlineData("SELECT @n = COUNT(*) FROM t", "")]
    [InlineData("SELECT TOP (1) @a = x, @b = y FROM t WHERE z = @p", "@p")]
    [InlineData("SELECT DISTINCT TOP 5 @a = x FROM t", "")]
    [InlineData("SELECT @a = ISNULL(x, 0), @b = y FROM t", "")]
    [InlineData("SELECT @n = @n + 1", "@n")]
    [InlineData("SELECT @n = x FROM t WHERE y = @n", "@n")]
    [InlineData("SELECT @n += COUNT(*) FROM t", "@n")]
    [InlineData("SET @x += 1", "@x")]
    [InlineData("SET @n = (SELECT COUNT(*) FROM t WHERE c = @p)", "@p")]
    [InlineData("SET @x.modify('delete /a')", "@x")]
    [InlineData("UPDATE t SET d = 1, @v = c = c + 1", "")]
    [InlineData("UPDATE t SET @v += 1", "@v")]
    [InlineData("DECLARE @n decimal(10, 2) = (SELECT COUNT(*) FROM t WHERE c = @p), @m int", "@p")]
    [InlineData("FETCH NEXT FROM cur INTO @a, @b", "")]
    [InlineData("SELECT c FROM t WHERE @p = 1 AND CASE WHEN @q = 2 THEN 1 END = 1", "@p,@q")]
    [InlineData("SELECT c, CASE @p WHEN 1 THEN 2 END FROM t WHERE a IN (@q, @r)", "@p,@q,@r")]
    [InlineData("SELECT @@ROWCOUNT", "")]
    [InlineData("EXEC dbo.p @id = @x", "@x")]
    [InlineData("EXECUTE @rc = dbo.p", "")]
    [InlineData("EXEC dbo.p @a = 1, @b = @y", "@y")]
    [InlineData("EXEC dbo.p @x, @b = 2", "@x")]
    [InlineData("INSERT t EXEC p @a = @b", "@b")]
    [InlineData("EXEC (@sql)", "@sql")]
    [InlineData("dbo.p @a = @b", "@b")]
    [InlineData("IF @x = 1 SELECT 1", "@x")]
    [InlineData("EXEC dbo.p @a = 1 IF @x = 1 SELECT 1", "@x")]
    public void OnlyTheNamesAStatementReads_AreUnresolved(string text, string expected) =>
        Assert.Equal(expected, string.Join(",", ParameterCard.FindUnresolvedVariables(text, NoParameters)));

    [Theory]
    [InlineData(1023L, "1,023 KB")]
    [InlineData(1_048_524L, "1,023.9 MB")]
    [InlineData(1_048_575L, "1.00 GB")]
    public void AMemoryGrant_TakesItsUnitFromTheRoundedNumber(long kb, string expected)
    {
        var culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            Assert.Equal(expected, PlanDisplayText.FormatMemoryGrantKB(kb));
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    [Theory]
    [InlineData(1023.4, "1,023 B")]
    [InlineData(1023.5, "1 KB")]
    [InlineData(1048575, "1 MB")]
    [InlineData(1073741823, "1.0 GB")]
    public void ADataSize_TakesItsUnitFromTheRoundedNumber(double bytes, string expected)
    {
        var culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            Assert.Equal(expected, PlanDisplayText.FormatBytes(bytes));
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    [Theory]
    [InlineData(59_949L, "59.9s")]
    [InlineData(59_950L, "1m 0s")]
    public void ADuration_DoesNotReadSixtySeconds(long ms, string expected) =>
        Assert.Equal(expected, MetricFormatter.FormatDuration(ms, CultureInfo.InvariantCulture));

    [Fact]
    public void AMinimapBranchAreaEndsAtItsLowestOperator()
    {
        var child = new PlanNode { X = 0, Y = 0 };
        var low = new PlanNode { X = 300, Y = 400 };
        child.Children.Add(low);

        var (_, y, _, height) = MinimapLayout.GetSubtreeRect(child, 1.0);

        Assert.Equal(low.Y + PlanLayoutEngine.GetNodeHeight(low) + 2, y + height, 3);
    }

    [Fact]
    public void AMinimapBranchAreaCoversBoxesAtTheirSmallestSize()
    {
        var child = new PlanNode { X = 0, Y = 0 };
        var low = new PlanNode { X = 300, Y = 400 };
        child.Children.Add(low);

        var (x, y, width, height) = MinimapLayout.GetSubtreeRect(child, 0.01);
        var box = MinimapLayout.GetNodeRect(low, 0.01);

        Assert.True(x + width >= box.X + box.Width);
        Assert.True(y + height >= box.Y + box.Height);
    }
}
