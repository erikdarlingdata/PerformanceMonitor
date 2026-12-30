/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10130: with the investigations arm on and the writes off, the tools that change state a client is served are three groups, the
/// investigation tools, the agent action tools and the change window tools (#9485), and the instructions it reads account for each
/// group with the right number. Each case starts the real host, reads the token's own <c>tools/list</c> and the instructions its
/// <c>initialize</c> returns, and holds every served write tool to a group, so a tool the arm starts serving that no group (and so no
/// instructions text) covers fails here. The counts come from what the host served, not from the policy's helpers that write the text.
/// </summary>
[Trait("Covers", "AllMcpTools")]
public sealed class DarlingMcpInstructionsChangeWindowToolsTests
{
    private const string LegacyToken = "0123456789abcdef0123456789abcdef";
    private const string AgentToken = "agent-token-value-bbbbbbbbbbbbbbb-2";

    private static bool Names(string text, string tool) =>
        Regex.IsMatch(text, "(?<![a-z0-9_])" + Regex.Escape(tool) + "(?![a-z0-9_])", RegexOptions.CultureInvariant);

    private static string Count(int count, string family) => count.ToString(CultureInfo.InvariantCulture) + " " + family;

    /// <summary>The legacy token under the arm, or a named agent token under the same settings: both are served the arm's tools.</summary>
    private static async Task<(HashSet<string> Tools, string Instructions)> ServedAsync(bool namedAgent, bool agentMuteRules)
    {
        McpConfig mcp;
        string bearer;
        Microsoft.AspNetCore.TestHost.TestServer server;
        if (namedAgent)
        {
            mcp = new McpConfig
            {
                AllowInvestigations = true,
                AllowAgentMuteRules = agentMuteRules,
                Tokens = new List<McpTokenEntry> { new() { Name = "triage-bot", Token = AgentToken, Role = McpTokenEntry.AgentRole } },
            };
            var set = DarlingMcpTokenSet.Resolve(mcp, "", DarlingMcpWritePolicy.ResolveForStart(mcp, "", out _), null);
            server = await DarlingMcpWritePolicyTests.BuildServer(mcp, "", tokens: set);
            bearer = AgentToken;
        }
        else
        {
            mcp = new McpConfig { AllowInvestigations = true, AllowAgentMuteRules = agentMuteRules };
            server = await DarlingMcpWritePolicyTests.BuildServer(mcp, LegacyToken);
            bearer = LegacyToken;
        }

        using (server)
        {
            var (status, body) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, bearer);
            Assert.Equal(StatusCodes.Status200OK, status);
            var tools = DarlingMcpWritePolicyTests.ToolsOf(body).Keys.ToHashSet(StringComparer.Ordinal);
            var instructions = await DarlingMcpNamedTokenTests.InstructionsAsync(server, bearer);
            return (tools, instructions);
        }
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task TheInvestigationsArm_EveryWriteToolServedIsInAGroupTheInstructionsAccountFor(bool namedAgent, bool agentMuteRules)
    {
        var (tools, instructions) = await ServedAsync(namedAgent, agentMuteRules);

        var writes = tools.Where(n => DarlingMcpWritePolicy.IsWrite(n) || DarlingMcpWritePolicy.IsInvestigation(n)).ToArray();
        var investigation = writes.Where(DarlingMcpWritePolicy.IsInvestigation).ToArray();
        var changeWindow = writes.Where(DarlingMcpWritePolicy.ChangeWindowTools.Contains).ToArray();
        var agentActions = writes.Where(n => !DarlingMcpWritePolicy.IsInvestigation(n)
            && !DarlingMcpWritePolicy.ChangeWindowTools.Contains(n)
            && DarlingMcpWritePolicy.IsAgentAction(n, DarlingMcpWritePolicy.AgentActionTools)).ToArray();

        /* Every write tool the arm serves is in one of the three groups: a fourth group would have no instructions text. */
        var uncovered = writes.Except(investigation).Except(changeWindow).Except(agentActions).Order(StringComparer.Ordinal).ToArray();
        Assert.True(uncovered.Length == 0, "the investigations arm serves write tools no instructions group covers: " + string.Join(", ", uncovered));

        Assert.NotEmpty(investigation);
        Assert.NotEmpty(agentActions);
        Assert.Equal(DarlingMcpWritePolicy.ChangeWindowTools.Order(StringComparer.Ordinal), changeWindow.Order(StringComparer.Ordinal));
        Assert.NotEmpty(changeWindow);

        /* The instructions name the investigation tools and the change window tools, and count the agent action tools and the change window tools. */
        Assert.All(investigation, tool => Assert.True(Names(instructions, tool), $"{tool} is served and the instructions do not name it"));
        Assert.All(changeWindow, tool => Assert.True(Names(instructions, tool), $"{tool} is served and the instructions do not name it"));
        Assert.Contains(Count(changeWindow.Length, "change window tools"), instructions, StringComparison.Ordinal);
        Assert.Contains(Count(agentActions.Length, "agent action tools"), instructions, StringComparison.Ordinal);
        Assert.True(instructions.Length <= DarlingMcpInstructionsBudgetTests.InstructionsBudget,
            $"the served instructions are {instructions.Length} characters; the budget is {DarlingMcpInstructionsBudgetTests.InstructionsBudget}");
    }
}
