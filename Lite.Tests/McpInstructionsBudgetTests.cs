/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>The size and content rules of the instructions Lite sends (#3898, #14474). Twin of Darling's <c>DarlingMcpInstructionsBudgetTests</c>.</summary>
[Trait("Covers", "AllMcpTools")]
public sealed class McpInstructionsBudgetTests
{
    /* Claude Code shows the model only the first 4,096 characters of a server's instructions (#14474). */
    private const int InstructionsBudget = 4_096;

    /// <summary>The text of a start that asked for the given switches with <paramref name="token"/>, over the tools it serves.</summary>
    internal static string TextFor(bool writes, bool serverAdmin, bool investigations, string? token = "0123456789abcdefghij", bool tokenless = false)
    {
        var all = McpWritePolicyTests.RegisteredTools();
        var serving = McpHostService.DecideServing(token, tokenless, writes, investigations);
        bool Registered(string n) => serving.Investigations || !McpInvestigationPolicy.IsInvestigationTool(n);
        var catalog = McpWritePolicy.ToolNames(all).Where(Registered).ToList();
        var served = McpWritePolicy.ToolNames(McpWritePolicy.FilterToolCollection(all, serving.Writes, serving.Writes && serverAdmin)).Where(Registered).ToList();
        return McpInstructions.Build(catalog, served, serving);
    }

    /// <summary>The length counts CRLF, which the raw string literals of a Windows build carry.</summary>
    [Theory]
    [InlineData(false, false, false, "0123456789abcdefghij", false)]
    [InlineData(true, false, false, "0123456789abcdefghij", false)]
    [InlineData(true, true, false, "0123456789abcdefghij", false)]
    [InlineData(false, false, true, "0123456789abcdefghij", false)]
    [InlineData(true, false, false, "short", false)]
    [InlineData(true, false, false, null, true)]
    public void Instructions_FitWhatClaudeCodeShows(bool writes, bool serverAdmin, bool investigations, string? token, bool tokenless)
    {
        var length = TextFor(writes, serverAdmin, investigations, token, tokenless).ReplaceLineEndings("\r\n").Length;
        Assert.True(length <= InstructionsBudget, $"the instructions are {length} characters; the limit is {InstructionsBudget}");
    }

    [Fact]
    public void Instructions_CarryNoPerFamilyToolReferenceTable()
    {
        var text = TextFor(writes: true, serverAdmin: true, investigations: false);
        Assert.DoesNotContain("### Wait Statistics Tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("### Query Performance Tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("### Blocking & Deadlock Tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("| Tool | Purpose | Key Parameters |", text, StringComparison.Ordinal);
        /* #5779: the last single-row table (get_query_store_health's capture modes) and the memory-pressure
           section went too; those tools' own descriptions carry both. */
        Assert.DoesNotContain("| Tool | Note |", text, StringComparison.Ordinal);
        Assert.DoesNotContain("## Memory pressure signals", text, StringComparison.Ordinal);
    }

    /// <summary>Twin of Darling's <c>DarlingMcpInstructionsBudgetTests.ShoutedEmphasis</c> (#5779). "CRITICAL"
    /// alone stays legal: it is also a severity value some tools return.</summary>
    private static readonly Regex ShoutedEmphasis = new(@"CRITICAL( on |:| —| for )|IMPORTANT|on this fleet", RegexOptions.CultureInvariant);

    /// <summary>#5779: neither the server instructions nor any served tool description shouts CRITICAL or
    /// IMPORTANT, or says "on this fleet".</summary>
    [Fact]
    public void InstructionsAndToolDescriptions_UsePlainEmphasis()
    {
        Assert.DoesNotMatch(ShoutedEmphasis, TextFor(writes: true, serverAdmin: true, investigations: false));

        var offenders = global::Lite.Tests.McpToolsListBudgetTests.Measure().Tools
            .Where(t => t.Description is not null && ShoutedEmphasis.IsMatch(t.Description))
            .Select(t => $"{t.Name}: \"{ShoutedEmphasis.Match(t.Description!).Value}\"")
            .ToList();
        Assert.True(offenders.Count == 0, "tool descriptions with shouted emphasis: " + string.Join("; ", offenders));
    }
}
