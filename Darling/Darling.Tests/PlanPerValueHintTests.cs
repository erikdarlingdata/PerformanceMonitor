/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12723: SQL Server adds PLAN PER VALUE to the OPTION list in the text of a plan variant, and a query that
/// holds the entry fails with "Incorrect syntax near 'PLAN'". <see cref="PlanPerValueHint.Remove"/> takes that
/// entry out, keeps every other hint of the list, and leaves any text it cannot read with certainty as it is.
/// </summary>
public sealed class PlanPerValueHintTests
{
    private const string Query = "SELECT a FROM dbo.t AS t WHERE t.a = @p";

    private const string Range =
        "PLAN PER VALUE(ObjectID = 101, QueryVariantID = 3, predicate_range([db].[dbo].[t].[a] = @p, 100.0, 1000000.0))";

    private const string Optional =
        "PLAN PER VALUE(ObjectID = 102, QueryVariantID = 1, optional_predicate(@p IS NULL))";

    [Fact]
    public void TheHintAloneInTheClause_TakesTheClauseWithIt()
    {
        Assert.Equal(Query, PlanPerValueHint.Remove($"{Query}\r\n    OPTION( {Range})"));
        Assert.Equal($"{Query};", PlanPerValueHint.Remove($"{Query} option ({Range});"));
        Assert.Equal(Query, PlanPerValueHint.Remove($"{Query} OPTION ({Optional})"));
    }

    [Fact]
    public void OtherHintsOfTheListStay_BeforeAndAfter()
    {
        Assert.Equal($"{Query} OPTION (RECOMPILE)", PlanPerValueHint.Remove($"{Query} OPTION (RECOMPILE, {Range})"));
        Assert.Equal($"{Query} OPTION (MAXDOP 1)", PlanPerValueHint.Remove($"{Query} OPTION ({Range}, MAXDOP 1)"));
        Assert.Equal(
            $"{Query} OPTION (RECOMPILE, MAXDOP 1)",
            PlanPerValueHint.Remove($"{Query} OPTION (RECOMPILE, {Optional}, MAXDOP 1)"));
    }

    [Fact]
    public void TwoHintsInOneList_LeaveValidText()
    {
        Assert.Equal(
            $"{Query} OPTION (MAXDOP 1)",
            PlanPerValueHint.Remove($"{Query} OPTION (MAXDOP 1, {Range}, {Optional})"));
        Assert.Equal(
            $"{Query} OPTION (MAXDOP 1)",
            PlanPerValueHint.Remove($"{Query} OPTION ({Range}, MAXDOP 1, {Optional})"));
        Assert.Equal(
            $"{Query} OPTION (MAXDOP 1)",
            PlanPerValueHint.Remove($"{Query} OPTION ({Range}, {Optional}, MAXDOP 1)"));
        Assert.Equal(Query, PlanPerValueHint.Remove($"{Query} OPTION ({Range}, {Optional})"));
    }

    [Fact]
    public void LowercaseAndOddSpacing_AreTheSameHint()
    {
        Assert.Equal(
            $"{Query} option(maxdop 1)",
            PlanPerValueHint.Remove(
                $"{Query} option(plan  per\tvalue (ObjectID = 1, QueryVariantID = 2, optional_predicate(@p IS NULL)),maxdop 1)"));
        Assert.Equal(
            Query,
            PlanPerValueHint.Remove($"{Query}\nOPTION\n(\n    Plan Per Value(ObjectID = 1, QueryVariantID = 2, optional_predicate(@p IS NULL))\n)"));
    }

    [Fact]
    public void ACommentBetweenTheWords_GoesWithTheHint()
    {
        Assert.Equal(
            $"{Query} OPTION (RECOMPILE)",
            PlanPerValueHint.Remove(
                $"{Query} OPTION (RECOMPILE, PLAN /* why */ PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)))"));
        Assert.Equal(
            $"{Query} OPTION (RECOMPILE)",
            PlanPerValueHint.Remove(
                $"{Query} OPTION (RECOMPILE, PLAN -- why\r\n PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)))"));
    }

    [Fact]
    public void ALineBreakThatEndsALineComment_Stays()
    {
        Assert.Equal($"{Query} -- why\r\n;", PlanPerValueHint.Remove($"{Query} -- why\r\nOPTION ({Range});"));
        Assert.Equal(
            $"{Query} OPTION (RECOMPILE-- why\r\n)",
            PlanPerValueHint.Remove($"{Query} OPTION (RECOMPILE, -- why\r\n{Range})"));
    }

    [Fact]
    public void ABracketedNameOrStringInsideTheHint_DoesNotUnbalanceIt()
    {
        Assert.Equal(
            Query,
            PlanPerValueHint.Remove(
                $"{Query} OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, predicate_range([d].[s].[t].[a)(] = N'))(', 100.0, 1000.0)))"));
    }

    [Fact]
    public void EveryStatementOfABatch_LosesItsHint()
    {
        Assert.Equal(
            $"{Query};\r\n{Query} OPTION (RECOMPILE);",
            PlanPerValueHint.Remove($"{Query} OPTION ({Range});\r\n{Query} OPTION ({Range}, RECOMPILE);"));
    }

    [Fact]
    public void AHintAfterAStringHoldingParentheses_IsStillTaken()
    {
        Assert.Equal(
            $"{Query} AND t.b = 'a)('",
            PlanPerValueHint.Remove($"{Query} AND t.b = 'a)(' OPTION ({Range})"));
    }

    [Theory]
    [InlineData("SELECT 'OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 3))' AS a")]
    [InlineData("SELECT 'it''s OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 3))' AS a")]
    [InlineData("SELECT N'OPTION (PLAN PER VALUE(ObjectID = 1))' AS a, 1 AS b")]
    public void HintWordsInsideAString_AreNotTouched(string text) =>
        Assert.Equal(text, PlanPerValueHint.Remove(text));

    [Theory]
    [InlineData("SELECT 1 AS a /* OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 3)) */")]
    [InlineData("SELECT 1 AS a /* outer /* OPTION (PLAN PER VALUE(ObjectID = 1)) */ OPTION (PLAN PER VALUE(ObjectID = 1)) */")]
    [InlineData("SELECT 1 AS a -- OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 3))")]
    [InlineData("SELECT 1 AS [OPTION (PLAN PER VALUE(x))]")]
    [InlineData("SELECT 1 AS \"OPTION (PLAN PER VALUE(x))\"")]
    public void HintWordsInsideACommentOrAQuotedName_AreNotTouched(string text) =>
        Assert.Equal(text, PlanPerValueHint.Remove(text));

    [Theory]
    [InlineData("INSERT INTO dbo.t (a) VALUES (1), (2) OPTION (MAXDOP 1)")]
    [InlineData("SELECT v.a FROM (VALUES (1, 2)) AS v(a, b) OPTION (RECOMPILE, MAXDOP 1)")]
    [InlineData("SELECT value FROM dbo.t WHERE a = @p OPTION (OPTIMIZE FOR (@p = 1), RECOMPILE)")]
    [InlineData("SELECT value FROM dbo.t OPTION (PLAN PER VALUES(1))")]
    public void ValuesAndAnOptionClauseWithoutTheHint_ComeBackIdentical(string text) =>
        Assert.Equal(text, PlanPerValueHint.Remove(text));

    [Theory]
    [InlineData("SELECT a FROM dbo.t AS t WHERE t.a = @p OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 3, predicate_range([a] = @p, 100.0")]
    [InlineData("SELECT a FROM dbo.t AS t WHERE t.a = @p OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL))")]
    [InlineData("SELECT a FROM dbo.t AS t WHERE t.a = @p OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)), MAXD")]
    [InlineData("SELECT a FROM dbo.t AS t WHERE t.b = 'x OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)))")]
    [InlineData("SELECT a FROM dbo.t AS t /* cut OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)))")]
    [InlineData("SELECT a FROM dbo.t AS t WHERE t.[b = 1 OPTION (PLAN PER VALUE(ObjectID = 1, QueryVariantID = 1, optional_predicate(@p IS NULL)))")]
    public void ATextCutOffInsideTheClauseOrARun_ComesBackAsItIs(string text) =>
        Assert.Equal(text, PlanPerValueHint.Remove(text));
}
