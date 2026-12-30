/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using Darling.Tests;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #8320 on Lite: the statement filter (#4348) sweeps every tool answer, and a value it names is replaced whole by
/// the withheld marker. A tool guide is prose the product wrote, so a guide the judge names is a wording defect
/// caught here, not a leak caught on a store. Darling's twin is <c>Darling.Tests/McpProseSurvivesStatementFilterTests</c>.
/// </summary>
[Trait("Covers", "AllMcpTools")]
public sealed class McpProseSurvivesStatementFilterTests
{
    /// <summary>Every served tool's guide tail, discovered from the served list and not a hand-kept roster, comes
    /// back from the judge as the same text. A tail that comes back as the marker names the tool and the verdict.
    /// #10822: this runs the <c>StatementFilterProseJudge</c> that Darling.Tests shares, the production pattern with
    /// a 30 second timeout, and not <see cref="SensitiveStatements.Text"/> with its 250 ms one, which a busy CI runner
    /// can outrun (#10806). A verdict that is still TimedOut at 30 seconds counts as withheld.</summary>
    [Fact]
    public void EveryServedGuideTail_ComesBackReadableFromTheStatementFilter()
    {
        var withheld = McpToolsListBudgetTests.Measure().Tools
            .Where(t => t.Tail is not null)
            .Select(t => (t.Name, Verdict: StatementFilterProseJudge.Verdict(t.Tail!)))
            .Where(t => t.Verdict != SensitiveStatements.Verdict.Clean)
            .Select(t => t.Name + " (" + t.Verdict + ")")
            .ToList();
        Assert.True(withheld.Count == 0, "guide tail(s) the statement filter withholds: " + string.Join(", ", withheld));
    }

    /// <summary>#13371: the missing-grant notes Lite stores and serves. Both still name the server role.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TheMissingGrantNotes_AreNotNamed(bool azure)
    {
        var note = azure
            ? new AzureDatabaseGrantMissingException("Sales", "pm", "pm").Message
            : IdentityCapacityCollector.SkipReasonText(IdentityCapacityCollector.SkipNoViewDefinition)!;
        Assert.Contains("##MS_DefinitionReader##", note, System.StringComparison.Ordinal);
        Assert.Same(note, SensitiveStatements.Text(note));
    }

    /// <summary>#10822: the shared test judge is a copy of the production check with a longer timeout, and a copy can
    /// drift into passing everything. A credential statement the production check withholds, from its own tests, is
    /// still named by the test judge.</summary>
    [Fact]
    public void TheProseJudge_StillNamesACredentialStatement()
    {
        const string flagged = "CREATE LOGIN [a] WITH PASSWORD = 'p'";
        Assert.Equal(SensitiveStatements.PlaceholderText, SensitiveStatements.Text(flagged));
        Assert.Equal(SensitiveStatements.Verdict.Named, StatementFilterProseJudge.Verdict(flagged));
    }

    /// <summary>#10822: <c>Text</c> judges the HTML-decoded form of a value that holds an ampersand too, and so must
    /// the test judge. The statement here has an entity for the space inside CREATE LOGIN (the production check's own case), so the text as written is
    /// clean and only the decoded form is named. A test judge that skipped the decode would pass it.</summary>
    [Fact]
    public void TheProseJudge_StillNamesACredentialStatementWrittenWithEntities()
    {
        const string flagged = "CREATE&#32;LOGIN [a] FROM WINDOWS";
        Assert.True(StatementScrubHeldJudge.Judge.Value(flagged) == SensitiveStatements.Verdict.Clean, "raw " + StatementScrubHeldJudge.Judge.Value(flagged));
        Assert.Equal(SensitiveStatements.PlaceholderText, SensitiveStatements.Text(flagged));
        Assert.Equal(SensitiveStatements.Verdict.Named, StatementFilterProseJudge.Verdict(flagged));
    }
}
