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
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #12920: the first statement of a cached procedure plan carries the procedure header and no parameter list. The
/// names the header declares are parameters, not local variables, on the Parameters card and in the repro script.
/// </summary>
public sealed class PlanViewerIssue12920Tests
{
    private static readonly IReadOnlyList<PlanParameter> NoParameters = new List<PlanParameter>();

    private static List<ParameterCardAnnotation> Card(string text) => ParameterCard.Annotations(
        NoParameters, text, PlanAnalyzer.MaskCommentsAndLiterals(text),
        ParameterCard.FindUnresolvedVariables(text, NoParameters, null));

    [Theory]
    [InlineData("CREATE PROCEDURE dbo.p @a int AS SELECT * FROM dbo.t WHERE a = @a")]
    [InlineData("create proc p (@a int, @b varchar(10) = 'x') as select @a, @b")]
    [InlineData("CREATE OR ALTER PROCEDURE [dbo].[p]\r\n    @a AS int = 5,\r\n    @b AS int OUTPUT\r\nWITH RECOMPILE\r\nAS\r\nSET @b = @a;")]
    [InlineData("ALTER PROCEDURE dbo.p /* why */ -- and\r\n @a dbo.list READONLY AS SELECT * FROM @a")]
    [InlineData("/* about */\r\nCREATE PROCEDURE dbo.p @a int, @b int WITH EXECUTE AS OWNER AS SELECT @a + @b")]
    [InlineData("CREATE FUNCTION dbo.f (@a int) RETURNS TABLE AS RETURN (SELECT @a AS a)")]
    [InlineData("CREATE FUNCTION dbo.f (@a int) RETURNS @r TABLE (a int) BEGIN INSERT @r SELECT @a; RETURN; END")]
    public void TheCard_CallsNoHeaderName_ALocalVariable(string text)
    {
        Assert.Empty(Card(text));
    }

    [Theory]
    [InlineData("CREATE PROCEDURE dbo.p @a int AS SELECT * FROM dbo.t WHERE a = @a AND b = @local")]
    [InlineData("CREATE FUNCTION dbo.f (@a int) RETURNS int BEGIN RETURN @a + @local END")]
    [InlineData("SELECT * FROM dbo.t WHERE b = @local")]
    public void TheCard_StillReports_ALocalVariableTheStatementReads(string text)
    {
        var line = Assert.Single(Card(text)).Text;

        Assert.Contains("@local", line, StringComparison.Ordinal);
        Assert.DoesNotContain("@a", line, StringComparison.Ordinal);
    }

    [Fact]
    public void AHeaderCutOffInsideItsList_DeclaresTheNamesItHolds()
    {
        Assert.Empty(Card("CREATE PROCEDURE dbo.p @a int = 1, @b int = @"));
        Assert.Empty(Card("CREATE PROCEDURE dbo.p (@a int, @b decimal(18,"));
    }

    [Fact]
    public void AHeaderParameterGivenUnknown_KeepsItsOptimizeForNote()
    {
        var line = Assert.Single(Card(
            "CREATE PROCEDURE dbo.p @a int AS SELECT * FROM dbo.t WHERE a = @a OPTION (OPTIMIZE FOR (@a UNKNOWN))")).Text;

        Assert.StartsWith("OPTIMIZE FOR UNKNOWN", line, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCard_ListsNoHeaderName_AsMissingFromAParameterList()
    {
        var parameters = new List<PlanParameter>
        {
            new() { Name = "@a", DataType = "int", CompiledValue = "1", RuntimeValue = "1" },
        };
        const string Text = "CREATE PROCEDURE dbo.p @a int, @b int AS SELECT @a, @b";

        Assert.Empty(ParameterCard.Annotations(parameters, Text, Text,
            ParameterCard.FindUnresolvedVariables(Text, parameters, null)));
    }

    [Fact]
    public void TheReproScript_WarnsOfTheHeader_AndCallsOnlyTheRealLocalWithoutAValue()
    {
        var script = ReproScriptBuilder.BuildReproScript(
            "CREATE PROCEDURE dbo.p @a int AS SELECT * FROM dbo.t WHERE a = @a AND b = @local", null, "<ShowPlanXML />", null);
        var warnings = script.Split('\n').Where(l => l.StartsWith(" - ", StringComparison.Ordinal)).ToList();

        Assert.Equal(2, warnings.Count);
        Assert.Contains("@a", warnings[0], StringComparison.Ordinal);
        Assert.Contains("@local", warnings[1], StringComparison.Ordinal);
        Assert.DoesNotContain("@a", warnings[1], StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("CREATE PROCEDURE dbo.p @a int, @b int AS SELECT @a, @b", true)]
    [InlineData("CREATE PROCEDURE dbo.p @a int AS SELECT @a", false)]
    [InlineData("CREATE PROCEDURE dbo.p AS SELECT 1", false)]
    public void TheHeaderWarning_NamesOnlyWhatTheScriptDoesNotDeclare(string text, bool namesB)
    {
        const string Plan = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><ParameterList>"
            + "<ColumnReference Column=\"@a\" ParameterDataType=\"int\" ParameterCompiledValue=\"(1)\" /></ParameterList></ShowPlanXML>";
        var warning = Assert.Single(ReproScriptBuilder.BuildReproScript(text, null, Plan, null).Split('\n'),
            l => l.StartsWith(" - ", StringComparison.Ordinal));

        Assert.DoesNotContain("@a", warning, StringComparison.Ordinal);
        Assert.Equal(namesB, warning.Contains("@b", StringComparison.Ordinal));
    }
}
