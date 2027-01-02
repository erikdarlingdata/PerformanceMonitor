/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8457: the Parameters card's variable scan reads code only. An <c>@name</c> inside a string literal (plain or
/// <c>N''</c>, with doubled quotes), a <c>--</c> or <c>/* */</c> comment, a <c>"quoted"</c> identifier or a
/// <c>[bracketed]</c> name is text, not a variable, so it is neither flagged as a local variable nor listed as
/// unresolved. The repro script's scan of the query text reads the same way.
/// </summary>
public sealed class PlanViewer8457VariableScanTests
{
    private static readonly IReadOnlyList<PlanParameter> NoParameters = new List<PlanParameter>();

    [Theory]
    [InlineData("SELECT * FROM dbo.t WHERE Email LIKE '%@example.com'")]
    [InlineData("SELECT * FROM dbo.t WHERE Note = N'ask @support'")]
    [InlineData("SELECT * FROM dbo.t WHERE Note = 'it''s @inside'")]
    [InlineData("SELECT 1 -- uses @StartDate from the caller")]
    [InlineData("SELECT 1 /* @StartDate comes from the caller */")]
    [InlineData("SELECT 1 /* outer /* @nested */ still @inside */")]
    [InlineData("SELECT [@x] FROM dbo.t")]
    [InlineData("SELECT \"@x\" FROM dbo.t")]
    [InlineData("SELECT '@unterminated")]
    public void TextInsideLiteralsCommentsAndDelimitedNames_IsNotAVariable(string text)
    {
        Assert.Empty(ParameterCard.FindUnresolvedVariables(text, NoParameters, null));
    }

    [Theory]
    [InlineData("SELECT * FROM dbo.t WHERE Email LIKE '%@example.com' AND Id = @id", "@id")]
    [InlineData("SELECT @id -- not @comment\r\n  FROM dbo.t", "@id")]
    [InlineData("SELECT /* @c */ @id FROM dbo.t", "@id")]
    [InlineData("SELECT 'it''s', @id FROM dbo.t", "@id")]
    [InlineData("SELECT N'@n', @id FROM dbo.t", "@id")]
    [InlineData("SELECT [@b], \"@q\", @id FROM dbo.t", "@id")]
    [InlineData("SELECT ']', [a]]@b], @id", "@id")]
    public void TheCodeVariable_IsStillFound_BesideTextThatOnlyLooksLikeOne(string text, string expected)
    {
        Assert.Equal([expected], ParameterCard.FindUnresolvedVariables(text, NoParameters, null));
    }

    [Fact]
    public void ANameWithACombiningMarkOrAConnector_IsOneToken()
    {
        // "@café" in decomposed form, e then U+0301; "‿" is connector punctuation. Both are word characters to \w.
        const string Cafe = "@cafe\u0301";
        const string Tie = "@x\u203Fy";
        var parameters = new List<PlanParameter>
        {
            new() { Name = Cafe, DataType = "int", CompiledValue = "1", RuntimeValue = "1" },
        };

        Assert.Equal([Cafe, Tie], VariableReferenceScanner.Scan($"SELECT {Cafe}, {Tie}"));
        Assert.Empty(ParameterCard.FindUnresolvedVariables($"SELECT * FROM dbo.t WHERE n = {Cafe}", parameters, null));
    }

    [Fact]
    public void ANameInCodeAndInAComment_IsListedOnce()
    {
        Assert.Equal(["@id"], ParameterCard.FindUnresolvedVariables("SELECT @id -- @id again", NoParameters, null));
    }

    [Fact]
    public void TheCard_ShowsNoLocalVariablesAnnotation_ForAnAddressInALiteral()
    {
        var text = "SELECT * FROM dbo.t WHERE Email LIKE '%@example.com'";
        var masked = PlanAnalyzer.MaskCommentsAndLiterals(text);
        var unresolved = ParameterCard.FindUnresolvedVariables(text, NoParameters, null);

        Assert.Empty(ParameterCard.Annotations(NoParameters, text, masked, unresolved));
    }

    [Fact]
    public void TheCard_ShowsNoUnresolvedVariablesAnnotation_ForANameInAComment()
    {
        var parameters = new List<PlanParameter>
        {
            new() { Name = "@id", DataType = "int", CompiledValue = "1", RuntimeValue = "1" },
        };
        var text = "SELECT * FROM dbo.t WHERE Id = @id -- @StartDate comes from the caller";
        var masked = PlanAnalyzer.MaskCommentsAndLiterals(text);
        var unresolved = ParameterCard.FindUnresolvedVariables(text, parameters, null);

        Assert.Empty(ParameterCard.Annotations(parameters, text, masked, unresolved));
    }

    [Fact]
    public void TheReproScript_DoesNotWarnOfAVariable_ForAnAddressInALiteralOrANameInAComment()
    {
        var script = ReproScriptBuilder.BuildReproScript(
            "SELECT * FROM dbo.t WHERE Email LIKE '%@example.com' -- @StartDate comes from the caller",
            "db", planXml: null, isolationLevel: null);

        Assert.DoesNotContain("Variables in query without values", script, StringComparison.Ordinal);
    }

    [Fact]
    public void TheReproScript_StillWarnsOfAVariableInCode()
    {
        var script = ReproScriptBuilder.BuildReproScript(
            "SELECT * FROM dbo.t WHERE Email LIKE '%@example.com' AND Id = @id",
            "db", planXml: null, isolationLevel: null);

        Assert.Contains("Variables in query without values: @id.", script, StringComparison.Ordinal);
    }

    /* #12864: a name the statement only puts a value into needs no value from the reader. */
    [Theory]
    [InlineData("EXEC dbo.P @A = @b OUTPUT", "@b")]
    [InlineData("INSERT INTO dbo.t EXEC dbo.P @Arg = @local", "@local")]
    [InlineData("EXEC @rc = dbo.P", "")]
    [InlineData("SELECT @x = col FROM dbo.t", "")]
    [InlineData("SET @x = 1", "")]
    [InlineData("SET @x += 1", "@x")]
    [InlineData("EXEC dbo.P @A = @A", "@A")]
    [InlineData("SET @x = 1; SELECT @x", "@x")]
    [InlineData("SELECT @@ROWCOUNT", "")]
    public void TheReproScript_WarnsOnlyOfTheVariablesTheQueryReads(string text, string expected)
    {
        var script = ReproScriptBuilder.BuildReproScript(text, "db", planXml: null, isolationLevel: null);

        if (expected.Length == 0)
            Assert.DoesNotContain("Variables in query without values", script, StringComparison.Ordinal);
        else
            Assert.Contains($"Variables in query without values: {expected}.", script, StringComparison.Ordinal);
    }

    /* #14563: a name the query only assigns to needs a declaration, or the script fails with error 137. */
    [Theory]
    [InlineData("SELECT @x = col FROM dbo.t WHERE id = @id", "@x")]
    [InlineData("SET @x = 1; SET @y = 2; SET @X = 3", "@x, @y")]
    [InlineData("FETCH NEXT FROM c INTO @x", "@x")]
    [InlineData("EXEC @rc = dbo.P @Arg = @id", "@rc")]
    [InlineData("SET @id = 1", "")]
    [InlineData("DECLARE @x int; SET @x = 1", "")]
    [InlineData("SET @x = 1; SELECT @x", "")]
    [InlineData("dbo.P @Arg = 1", "")]
    [InlineData("CREATE PROCEDURE dbo.P @x int OUTPUT AS SET @x = 1", "")]
    [InlineData("SELECT @@ROWCOUNT", "")]
    public void TheReproScript_NamesTheVariablesThatNeedOnlyADeclaration(string text, string expected)
    {
        const string plan = """
            <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>
            <ParameterList><ColumnReference Column="@id" ParameterDataType="int" ParameterCompiledValue="(7)" /></ParameterList>
            </QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>
            """;
        var script = ReproScriptBuilder.BuildReproScript(text, "db", plan, isolationLevel: null);

        if (expected.Length == 0)
            Assert.DoesNotContain("Variables to declare", script, StringComparison.Ordinal);
        else
            Assert.Contains($" - Variables to declare: {expected}. The query only assigns to ", script, StringComparison.Ordinal);
    }
}
