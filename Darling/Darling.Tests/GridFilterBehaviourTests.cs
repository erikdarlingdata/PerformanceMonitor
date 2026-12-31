/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Per-column filters on the web dashboard's shared table renderer (#4843), from the shipped <c>panels.js</c> run under Node (<c>web-grid-filter-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class GridFilterBehaviourTests
{
    private static readonly ScenarioRuns Harness = new(RunHarness);

    private static JsonElement Run(string scenario) => Harness.Get(scenario);

    private static JsonElement RunHarness(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-grid-filter-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the grid filter harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the grid filter harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string Str(JsonElement r, string name) => r.GetProperty(name).GetString()!;

    private static bool Bool(JsonElement r, string name) => r.GetProperty(name).GetBoolean();

    private static string[] Arr(JsonElement r, string name) => r.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void AFilter_NarrowsTheRows_CaseInsensitively_AndSaysSo()
    {
        var r = Run("narrows");
        Assert.Equal(new[] { "Alpha", "beta", "ALPHA two" }, Arr(r, "before"));
        Assert.Equal(new[] { true, true, true, true }, r.GetProperty("hasButtons").EnumerateArray().Select(e => e.GetBoolean()).ToArray());
        Assert.Equal(new[] { "Alpha", "ALPHA two" }, Arr(r, "after"));
        Assert.Equal("Showing 2 of 3 rows", Str(r, "count"));
        Assert.Equal(new[] { "Name: ALPHA×" }, Arr(r, "chips"));
        Assert.Equal("true", Str(r, "pressed"));
    }

    [Fact]
    public void TheMatch_ReadsTheRenderedText_AListCellAndAFormattedNumberIncluded()
    {
        var r = Run("listAndFormatted");
        Assert.Equal(new[] { "Alpha", "ALPHA two" }, Arr(r, "list"));
        // A comma separates alternatives in Contains (#11288): "blue, hot" matches a cell holding either.
        Assert.Equal(new[] { "Alpha", "beta", "ALPHA two" }, Arr(r, "listExact"));
        Assert.Equal(new[] { "n" }, Arr(r, "formatted"));
    }

    [Fact]
    public void ANumberTypedWithItsSeparators_IsOneTerm_NotAList()
    {
        var r = Run("thousandsTerm");
        // 1,000 keeps the cell that renders 1,000. It does not split into 1 and 000, which would also keep 100 (a 1),
        // 2,000 (a 000) and 10,000 (both) (#11288).
        Assert.Equal(new[] { "k" }, Arr(r, "contains"));
        Assert.Equal(new[] { "h", "t", "w", "d" }, Arr(r, "notContains"));
        Assert.Equal(new[] { "k", "d" }, Arr(r, "containsList"));
        // 1,0 is not a thousands number: it still splits into 1 and 0.
        Assert.Equal(new[] { "k", "h", "t", "w" }, Arr(r, "containsSplit"));
    }

    [Fact]
    public void SeveralFilters_CombineWithAnd()
    {
        var r = Run("ands");
        Assert.Equal(new[] { "Alpha" }, Arr(r, "both"));
        Assert.Equal(new[] { "Name: alpha×", "Tags: red×" }, Arr(r, "chips"));
        Assert.Equal("Showing 1 of 3 rows", Str(r, "count"));
    }

    [Fact]
    public void TheFilter_AndTheOpenBox_SurviveARebuild_AndAnotherServerIsUnaffected()
    {
        var r = Run("repaint");
        Assert.Equal(new[] { "beta" }, Arr(r, "rebuilt"));
        Assert.Equal("Showing 1 of 3 rows", Str(r, "count"));
        Assert.Equal("beta", Str(r, "boxValue"));
        Assert.Equal("Filter Name", Str(r, "boxLabel"));
        Assert.Equal(new[] { "Alpha", "beta", "ALPHA two" }, Arr(r, "otherServer"));
        Assert.False(Bool(r, "otherBox"));
        Assert.Equal("", Str(r, "otherCount"));
        Assert.Equal(new[] { "beta" }, Arr(r, "backToA"));
    }

    [Fact]
    public void Escape_ClosesTheBox_AndReturnsFocusToTheHeaderButton()
    {
        var r = Run("escape");
        Assert.True(Bool(r, "openFocus"));
        Assert.True(Bool(r, "closed"));
        Assert.True(Bool(r, "refocus"));
        Assert.True(Bool(r, "reopened"));
        Assert.True(Bool(r, "toggledClosed"));
        Assert.Equal("none", Str(r, "sortStateUntouched"));
    }

    [Fact]
    public void CopyAndCsv_CarryTheFilteredRows_InSortOrder_WithEveryColumn()
    {
        var r = Run("exportFiltered");
        Assert.Equal(new[] { "Alpha", "ALPHA two" }, Arr(r, "shown"));
        Assert.Equal("Name\tA\tB\tTags\nAlpha\t3\t30\tred; hot\nALPHA two\t2\t20\tblue; hot", Str(r, "copy"));
        // The Tags values hold a semicolon, so the CSV quotes them whatever the separator is: a spreadsheet whose
        // list separator is a semicolon would otherwise split "red; hot" into two cells.
        Assert.Equal("Name,A,B,Tags\r\nAlpha,3,30,\"red; hot\"\r\nALPHA two,2,20,\"blue; hot\"", Str(r, "csv"));
        Assert.Equal("Exported 2 rows.", Str(r, "status"));
    }

    [Fact]
    public void ClearingOneFilter_AndClearingAll_RestoreTheRows()
    {
        var r = Run("clearing");
        Assert.Equal(new[] { "Alpha" }, Arr(r, "afterOne"));
        Assert.Equal(new[] { "Tags: red×" }, Arr(r, "chipsAfterOne"));
        Assert.Equal("red", Str(r, "boxAfterOne"));
        Assert.Equal(3, Arr(r, "afterAll").Length);
        Assert.Equal("", Str(r, "countAfterAll"));
        Assert.Empty(Arr(r, "chipsAfterAll"));
        Assert.Equal(3, Arr(r, "rebuiltAfterAll").Length);
        Assert.True(Bool(r, "openSurvivedClearAll"));
        Assert.Equal(new[] { "beta" }, Arr(r, "typedAfterRebuild"));
        Assert.Equal(3, Arr(r, "afterBoxClear").Length);
    }

    [Fact]
    public void FilterFalse_AndControlColumns_DrawNoFilterButton()
    {
        var r = Run("plain");
        Assert.True(Bool(r, "noButtons"));
        Assert.Equal(new[] { true, false, true, true }, r.GetProperty("perColumn").EnumerateArray().Select(e => e.GetBoolean()).ToArray());
        Assert.False(Bool(r, "controlColumn"));
        Assert.Equal(3, Arr(r, "heads").Length);
    }

    // The operators scenario: Name (text), CPU (int), Pct (pct), Seen (time) over five rows:
    //   alpha/1000/12.5/instant, beta/950/0/null, gamma/0/null/instant, ""/null/99/"", "-"/90/100/instant.
    // A null or "" cell draws the em dash; the literal "-" is a real value.
    private static readonly string[] Dash = { "\u2014" };

    [Fact]
    public void Typing_WithoutPickingAnOperator_IsStillTheSubstringMatch_AndTheBoxIsThere()
    {
        var r = Run("operators");
        Assert.True(Bool(r, "noPick"));
        Assert.Equal(new[] { "alpha" }, Arr(r, "defaultContains"));
    }

    [Fact]
    public void TheOperatorList_FollowsTheColumnKind()
    {
        var r = Run("operators");
        Assert.Equal(new[] { "Contains", "Does not contain", "Equals", "Not equals", ">", ">=", "<", "<=", "Is empty", "Is not empty" }, Arr(r, "cpuOps"));
        Assert.Equal(new[] { "Contains", "Does not contain", "Equals", "Not equals", "Starts with", "Ends with", "Is empty", "Is not empty" }, Arr(r, "nameOps"));
        Assert.Equal(new[] { "Contains", "Does not contain", "Is empty", "Is not empty" }, Arr(r, "timeOps"));
    }

    [Fact]
    public void NumericOperators_CompareTheRawNumber_NotTheText()
    {
        var r = Run("operators");
        // "> 900" matches 1000 (rendered "1,000") and 950; as a string, "1,000" sorts before "900".
        Assert.Equal(new[] { "alpha", "beta" }, Arr(r, "gt900"));
        Assert.Empty(Arr(r, "gt1000"));
        Assert.Equal(new[] { "alpha" }, Arr(r, "gte1000"));
        Assert.Equal(new[] { "gamma", "-" }, Arr(r, "lt950"));
        Assert.Equal(new[] { "beta", "gamma", "-" }, Arr(r, "lte950"));
        // A typed "50%" is the number 50; a cell with no number never satisfies an ordering.
        Assert.Equal(new[] { "\u2014", "-" }, Arr(r, "pctGt50"));
        Assert.Empty(Arr(r, "textGtNotNumber"));
    }

    [Fact]
    public void EqualsAndNotEquals_OnANumberColumn_CompareNumbers()
    {
        var r = Run("operators");
        Assert.Equal(new[] { "alpha" }, Arr(r, "eq1000"));
        Assert.Equal(new[] { "beta", "gamma", "\u2014", "-" }, Arr(r, "ne1000"));
    }

    [Fact]
    public void TextOperators_EqualsNotEqualsStartsWithEndsWith_IgnoreCase_AndTakeCommaAlternatives()
    {
        var r = Run("operators");
        Assert.Equal(new[] { "alpha" }, Arr(r, "eqAlpha"));
        Assert.Equal(new[] { "alpha", "beta" }, Arr(r, "eqList"));
        Assert.Equal(new[] { "gamma", "\u2014", "-" }, Arr(r, "neList"));
        Assert.Equal(new[] { "alpha" }, Arr(r, "starts"));
        Assert.Equal(new[] { "beta" }, Arr(r, "ends"));
    }

    /* #13252: a statement cell is matched on its whole text once, on one line, and Equals takes a statement with commas. */
    [Fact]
    public void AStatementCell_IsMatchedOnItsWholeText_Once()
    {
        var r = Run("statements");
        Assert.Equal(new[] { "short" }, Arr(r, "eqShort"));
        Assert.Equal(new[] { "long" }, Arr(r, "eqLong"));
        Assert.Equal(new[] { "long" }, Arr(r, "eqLongOneLine"));
        Assert.Equal(new[] { "short", "other" }, Arr(r, "eqList"));
        Assert.Equal(new[] { "long", "other" }, Arr(r, "neShort"));
        Assert.Equal(new[] { "short", "other" }, Arr(r, "neLong"));
        Assert.Equal(new[] { "long" }, Arr(r, "tail"));
        Assert.Equal(new[] { "long" }, Arr(r, "acrossLines"));
        Assert.Empty(Arr(r, "acrossJoin"));
        Assert.Equal(new[] { "short" }, Arr(r, "endsShort"));
    }

    [Fact]
    public void Contains_TakesCommaAlternatives_LikeTheDesktop()
    {
        var r = Run("operators");
        Assert.Equal(new[] { "alpha", "gamma" }, Arr(r, "containsList"));
    }

    [Fact]
    public void DoesNotContain_ExcludesEveryTerm_IgnoresCase_AndPassesABlankOrNullCell()
    {
        var r = Run("operators");
        // One term: "alp" drops alpha only. The blank name (drawn as a dash) and "-" hold nothing of it, so they pass.
        Assert.Equal(new[] { "beta", "gamma", "\u2014", "-" }, Arr(r, "ncOne"));
        Assert.Equal(new[] { "beta", "gamma", "\u2014", "-" }, Arr(r, "ncCase"));
        // A comma list drops a cell holding any of the terms.
        Assert.Equal(new[] { "beta", "\u2014", "-" }, Arr(r, "ncList"));
        // The null CPU cell holds no "0", so it is the only row left; every other value holds a zero.
        Assert.Equal(Dash, Arr(r, "ncNullCell"));
        Assert.Equal(new[] { "alpha", "beta", "gamma", "\u2014", "-" }, Arr(r, "ncBlankCell"));
        Assert.Equal(new[] { "Name: Does not contain alp×" }, Arr(r, "ncChip"));
    }

    [Fact]
    public void IsEmpty_IsTheMissingValue_NeverAZero_AndNeverTheLiteralDash()
    {
        var r = Run("operators");
        // Name "" is empty; the literal "-" is a value.
        Assert.Equal(Dash, Arr(r, "nameEmpty"));
        Assert.Equal(new[] { "alpha", "beta", "gamma", "-" }, Arr(r, "nameNotEmpty"));
        // CPU 0 (gamma) is a value; only the null is empty.
        Assert.Equal(Dash, Arr(r, "cpuEmpty"));
        Assert.Equal(new[] { "alpha", "beta", "gamma", "-" }, Arr(r, "cpuNotEmpty"));
        // Pct 0 (beta) is a value; only gamma's null is empty.
        Assert.Equal(new[] { "gamma" }, Arr(r, "pctEmpty"));
        // Seen: null and "" are empty on a time column too.
        Assert.Equal(new[] { "beta", "\u2014" }, Arr(r, "seenEmpty"));
        Assert.Equal(new[] { "alpha", "gamma", "-" }, Arr(r, "seenNotEmpty"));
    }

    [Fact]
    public void AnOperatorFilter_ShowsInTheChip_SurvivesARebuild_AndTheValuelessOnesHideTheTextBox()
    {
        var r = Run("operators");
        Assert.Equal(new[] { "CPU: > 900×" }, Arr(r, "chip"));
        Assert.Equal(new[] { "alpha", "beta" }, Arr(r, "rebuilt"));
        Assert.Equal("gt", Str(r, "rebuiltOp"));
        Assert.Equal(new[] { "CPU: Is empty×" }, Arr(r, "emptyChip"));
        Assert.Equal("none", Str(r, "emptyBoxHidden"));
    }
}
