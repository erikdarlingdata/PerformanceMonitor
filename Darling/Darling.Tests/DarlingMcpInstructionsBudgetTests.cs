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
using System.Text.RegularExpressions;
using ModelContextProtocol.Server;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>The size and content rules of the instructions the service sends (#3898, #14474).</summary>
[Trait("Covers", "AllMcpTools")]
public sealed class DarlingMcpInstructionsBudgetTests
{
    /* Claude Code shows the model only the first 4,096 characters of a server's instructions (#14474). */
    internal const int InstructionsBudget = 4_096;

    /// <summary>The length as sent by a Windows build, whose raw string literals carry CRLF.</summary>
    internal static int SentLength(string text) => text.ReplaceLineEndings("\r\n").Length;

    /// <summary>Every configuration the host can send, on /, /core and /lean, with and without a front door: the legacy token under each
    /// write policy, and each named role.</summary>
    [Fact]
    public void Instructions_FitWhatClaudeCodeShows_InEveryConfiguration()
    {
        var peers = DarlingPeerDirectory.Snapshot.Empty;
        var catalog = Catalog();
        var texts = new Dictionary<string, string>(StringComparer.Ordinal);
        var policies = new (string Name, DarlingMcpWritePolicy.Effective Policy)[]
        {
            ("writes off", DarlingMcpWritePolicy.Effective.Off),
            ("writes on", new(Writes: true, ServerAdmin: false)),
            ("server admin on", new(Writes: true, ServerAdmin: true)),
            ("investigations", new(Writes: false, ServerAdmin: false, Investigations: true)),
        };
        foreach (var (name, policy) in policies)
        {
            var served = Served(policy);
            foreach (var mute in new[] { true, false })
            {
                foreach (var frontDoor in new[] { false, true })
                {
                    var suffix = (mute ? "" : ", agent mute rules off") + (frontDoor ? ", front door" : "");
                    texts[name + suffix] = DarlingMcpInstructions.Build(peers, catalog, served, mute, frontDoor);
                    texts["named token, " + name + suffix] = DarlingMcpInstructions.BuildForNamedToken(peers, catalog, served, policy, mute, frontDoor);
                }
            }
        }

        foreach (var (name, text) in texts.ToList())
        {
            texts["/core, " + name] = DarlingCoreToolProfile.CoreInstructions(text);
            texts["/lean, " + name] = DarlingLeanToolProfile.LeanInstructions(text);
        }

        var over = texts.Where(t => SentLength(t.Value) > InstructionsBudget).Select(t => $"{t.Key}: {SentLength(t.Value)}").ToList();
        Assert.True(over.Count == 0, $"over {InstructionsBudget} characters: " + string.Join("; ", over));
    }

    /// <summary>The picks lead, and /core names only tools it serves.</summary>
    [Fact]
    public void PickingATool_ComesFirst_AndCoreNamesOnlyToolsItServes()
    {
        static List<string> Picked(string text)
        {
            var start = text.IndexOf("## Picking a tool", StringComparison.Ordinal);
            var end = text.IndexOf("\n## ", start, StringComparison.Ordinal);
            return Regex.Matches(text[start..end], "`([a-z_]+)`").Select(m => m.Groups[1].Value).ToList();
        }

        var text = DarlingMcpInstructions.Text;
        Assert.Equal(text.IndexOf("## ", StringComparison.Ordinal), text.IndexOf("## Picking a tool", StringComparison.Ordinal));
        Assert.Contains("get_job_history", Picked(text));
        Assert.All(Picked(text), name => Assert.Contains(name, Catalog()));

        var core = DarlingCoreToolProfile.CoreInstructions(text);
        Assert.NotEmpty(Picked(core));
        var named = Regex.Matches(core, "`([a-z_]+)`").Select(m => m.Groups[1].Value).Where(Catalog().Contains).Distinct();
        Assert.All(named, name => Assert.Contains(name, DarlingCoreToolProfile.Closure));
    }

    /// <summary>The defect this whole phase fixes: a "Tool Reference" table restates what a tool's own
    /// description already says, and nothing enforces that the copies agree (#3696, #3821). This fails if
    /// either the old family headings or the old three-column table shape comes back wholesale. #5779 also
    /// dropped the last single-row "Notes" table (<c>get_query_store_health</c>'s capture modes, which its own
    /// description carries), so no tool table of any shape is left.</summary>
    [Fact]
    public void Instructions_CarryNoPerFamilyToolReferenceTable()
    {
        var text = DarlingMcpInstructions.Text;
        Assert.DoesNotContain("### Diagnostic-analysis tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("### Core data-read tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("### Trend data-read tools", text, StringComparison.Ordinal);
        Assert.DoesNotContain("| Tool | Purpose | Key Parameters |", text, StringComparison.Ordinal);
        Assert.DoesNotContain("| Tool | Note |", text, StringComparison.Ordinal);
    }

    /// <summary>The emphasis words the instructions and descriptions use instead of saying the thing plainly
    /// (#5779), and the phrase that cites a measurement by the place it was taken. "CRITICAL" alone stays
    /// legal: it is also a severity value some tools return.</summary>
    internal static readonly Regex ShoutedEmphasis = new(@"CRITICAL( on |:| —| for )|IMPORTANT|on this fleet", RegexOptions.CultureInvariant);

    /// <summary>#5779: neither the server instructions nor any served tool description shouts CRITICAL or
    /// IMPORTANT, or says "on this fleet".</summary>
    [Fact]
    public void InstructionsAndToolDescriptions_UsePlainEmphasis()
    {
        Assert.DoesNotMatch(ShoutedEmphasis, DarlingMcpInstructions.Text);
        Assert.DoesNotMatch(ShoutedEmphasis, DarlingCoreToolProfile.CoreNote);

        var offenders = McpToolsListBudgetTests.Measure().Tools
            .Where(t => t.Description is not null && ShoutedEmphasis.IsMatch(t.Description))
            .Select(t => $"{t.Name}: \"{ShoutedEmphasis.Match(t.Description!).Value}\"")
            .ToList();
        Assert.True(offenders.Count == 0, "tool descriptions with shouted emphasis: " + string.Join("; ", offenders));
    }

    private static List<string> Catalog() => DarlingMcpWritePolicy.ToolNames(McpToolsListBudgetTests.BuildServedTools().Tools);

    private static List<string> Served(DarlingMcpWritePolicy.Effective policy)
    {
        var all = new McpServerPrimitiveCollection<McpServerTool>();
        foreach (var tool in McpToolsListBudgetTests.BuildServedTools().Tools)
            all.Add(tool);
        return DarlingMcpWritePolicy.ToolNames(DarlingMcpWritePolicy.FilterToolCollection(all, policy));
    }

    /// <summary>#5789: the count is the served set's, and the sentence names the switch that is off.</summary>
    [Theory]
    [InlineData(false, false, ": the write tools are off.")]
    [InlineData(true, false, ": mcp.allowServerAdmin is off.")]
    [InlineData(true, true, ".")]
    public void ServedCount_IsTheServedSet_AndNamesTheSwitchThatIsOff(bool writes, bool serverAdmin, string ending)
    {
        var catalog = Catalog();
        var served = Served(new DarlingMcpWritePolicy.Effective(writes, serverAdmin));
        Assert.True(served.Count < catalog.Count);

        Assert.Contains($"This server exposes {served.Count} of its {catalog.Count} tools{ending}",
            DarlingMcpInstructions.Build(DarlingPeerDirectory.Snapshot.Empty, catalog, served), StringComparison.Ordinal);
    }

    /// <summary>#5789 correction: no sentence of the rendered instructions points a client at a tool this server
    /// does not serve. Every backticked name that is a Darling tool must be in the served set, for each switch state.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void RenderedInstructions_NameOnlyServedTools(bool writes, bool serverAdmin)
    {
        var catalog = Catalog();
        var served = Served(new DarlingMcpWritePolicy.Effective(writes, serverAdmin));
        var text = DarlingMcpInstructions.Build(DarlingPeerDirectory.Snapshot.Empty, catalog, served);

        var named = Regex.Matches(text, "`([a-z][a-z0-9_]*)`").Select(m => m.Groups[1].Value).ToHashSet(StringComparer.Ordinal);
        var unserved = named.Where(n => catalog.Contains(n) && !served.Contains(n)).OrderBy(n => n, StringComparer.Ordinal).ToList();

        Assert.True(named.Count(catalog.Contains) > 10, "the scan found almost no tool names; the backtick pattern no longer matches the text");
        Assert.True(unserved.Count == 0, "the instructions name tools this configuration does not serve: " + string.Join(", ", unserved));
    }

    /// <summary>#9474: the names the instructions count come from the service's tool attributes, and they are exactly the host's
    /// registered catalog (less <c>call_tool</c>), so the count never needs a hand edit when a tool is added.</summary>
    [Fact]
    public void RegisteredToolNames_AreTheHostCatalog()
    {
        Assert.Equal(
            Catalog().OrderBy(n => n, StringComparer.Ordinal).ToArray(),
            DarlingMcpInstructions.RegisteredToolNames().OrderBy(n => n, StringComparer.Ordinal).ToArray());
    }
}
