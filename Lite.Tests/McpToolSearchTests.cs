/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9388 <c>find_tools</c> on Lite, the twin of <c>Darling.Tests.McpToolSearchTests</c>. The match, rank and render rules are the
/// shared <see cref="McpToolSearch"/> and are tested there. This class checks what is Lite's own: the registered tool, the served-set
/// rule through the host's own registration, and the size of its answer over Lite's real tools.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpToolSearchTests
{
    private static async Task<string[]> FoundAsync(Microsoft.AspNetCore.TestHost.TestServer server, string query)
    {
        var body = await McpWritePolicyTests.PostAsync(server,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"" + McpToolSearch.ToolName + "\",\"arguments\":" +
            JsonSerializer.Serialize(new { query, detail = "names", limit = 50 }) + "}}");
        var dataLine = body.Split('\n').FirstOrDefault(l => l.StartsWith("data:", StringComparison.Ordinal));
        using var response = JsonDocument.Parse(dataLine is null ? body : dataLine["data:".Length..].Trim());
        var result = response.RootElement.GetProperty("result");
        Assert.False(result.TryGetProperty("isError", out var isError) && isError.GetBoolean(), "find_tools answered as an error: " + body);
        using var answer = JsonDocument.Parse(result.GetProperty("content")[0].GetProperty("text").GetString()!);
        return answer.RootElement.TryGetProperty("tools", out var found)
            ? found.EnumerateArray().Select(t => t.GetString()!).ToArray()
            : Array.Empty<string>();
    }

    /// <summary>D6 lockstep, on the registered tool object (no source text): the same shared name, description and parameters as
    /// Darling's registered tool, which its own test asserts against the same constants.</summary>
    [Fact]
    public void TheRegisteredTool_HasTheSharedNameDescriptionAndParameters()
    {
        var tool = McpToolsListBudgetTests.BuildServedTools().Tools
            .Single(t => t.ProtocolTool.Name == McpToolSearch.ToolName).ProtocolTool;

        Assert.Equal(McpToolSearchToolText.Description, tool.Description);
        var properties = tool.InputSchema.GetProperty("properties");
        Assert.Equal(new[] { "detail", "limit", "query" }, properties.EnumerateObject().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray());
        Assert.Equal(McpToolSearchToolText.QueryParameter, properties.GetProperty("query").GetProperty("description").GetString());
        Assert.Equal(McpToolSearchToolText.DetailParameter, properties.GetProperty("detail").GetProperty("description").GetString());
        Assert.Equal(McpToolSearchToolText.LimitParameter, properties.GetProperty("limit").GetProperty("description").GetString());
        Assert.Equal(new[] { "query" }, tool.InputSchema.GetProperty("required").EnumerateArray().Select(r => r.GetString()).ToArray());
    }

    [Fact]
    public async Task WithWritesOff_NoWriteToolOrInvestigationToolIsNamed_AndTheReadsAre()
    {
        using var server = await McpWritePolicyTests.BuildServer(allowWrites: false);

        foreach (var hidden in new[] { "mute_analysis_finding", "unmute_analysis_finding", "claim_investigation_request", "submit_investigation_report", "correct_investigation_report" })
        {
            Assert.DoesNotContain(hidden, await FoundAsync(server, hidden));
        }

        Assert.Contains("list_servers", await FoundAsync(server, "list_servers"));
        Assert.DoesNotContain(McpToolSearch.ToolName, await FoundAsync(server, McpToolSearch.ToolName));
    }

    /// <summary>The notes the <c>find_tools</c> answer for one query carries.</summary>
    private static async Task<string[]> NotesFromAsync(Microsoft.AspNetCore.TestHost.TestServer server, string query)
    {
        var body = await McpWritePolicyTests.PostAsync(server,
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"" + McpToolSearch.ToolName + "\",\"arguments\":" +
            JsonSerializer.Serialize(new { query, detail = "names", limit = 50 }) + "}}");
        var dataLine = body.Split('\n').FirstOrDefault(l => l.StartsWith("data:", StringComparison.Ordinal));
        using var response = JsonDocument.Parse(dataLine is null ? body : dataLine["data:".Length..].Trim());
        var result = response.RootElement.GetProperty("result");
        Assert.False(result.TryGetProperty("isError", out var isError) && isError.GetBoolean(), "find_tools answered as an error: " + body);
        using var answer = JsonDocument.Parse(result.GetProperty("content")[0].GetProperty("text").GetString()!);
        return answer.RootElement.TryGetProperty("notes", out var notes)
            ? notes.EnumerateArray().Select(n => n.GetString()!).ToArray()
            : Array.Empty<string>();
    }

    /// <summary>#9584: Lite serves MCP over stateless HTTP too, so a client that connected before an upgrade keeps its old tool list. The
    /// answer carries one plain note that a tool named here which the client cannot call needs a reconnect, with a match and with none.
    /// Lite has no <c>call_tool</c>, so its note does not name one.</summary>
    [Theory]
    [InlineData("list_servers")]
    [InlineData("zzzzqq")]
    public async Task TheAnswer_CarriesOneReconnectNote_ThatNamesNoCallTool(string query)
    {
        using var server = await McpWritePolicyTests.BuildServer(allowWrites: false);

        var notes = await NotesFromAsync(server, query);

        var note = Assert.Single(notes, n => n.Contains("reconnect", StringComparison.OrdinalIgnoreCase));
        Assert.Contains("connects", note, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("call_tool", note, StringComparison.Ordinal);
    }

    private static string[] NamesOf(string answer)
    {
        using var document = JsonDocument.Parse(answer);
        return document.RootElement.GetProperty("tools").EnumerateArray().Select(t => t.GetString()!).ToArray();
    }

    /// <summary>#11237: punctuation on either end of a query word is not part of it, so a question passed as typed answers the same tools
    /// in the same order as its bare words, over Lite's real tools. The shared rank rules are tested in Darling.Tests.McpToolSearchTests.</summary>
    [Theory]
    [InlineData("(blocking)", "blocking")]
    [InlineData("blocking?", "blocking")]
    [InlineData("Deadlock.", "deadlock")]
    [InlineData("\"get_wait_stats\",", "get_wait_stats")]
    [InlineData("what is (blocking)?", "what is blocking")]
    public void AQueryWordWithPunctuationOnIt_AnswersTheSameToolsInTheSameOrderAsTheBareWord(string punctuated, string bare)
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;

        var plain = NamesOf(McpToolSearch.Render(tools, bare, "names", McpToolSearch.MaxLimit));
        var typed = NamesOf(McpToolSearch.Render(tools, punctuated, "names", McpToolSearch.MaxLimit));

        Assert.NotEmpty(plain);
        Assert.Equal(plain, typed);
    }

    /// <summary>#11488: the blocked-process read says "blocked" and never "blocking", so a search for blocking left it off the answer. Its head
    /// now names blocking, so it lists within the first eight of Lite's tools for the bare word and for the word in brackets.</summary>
    [Theory]
    [InlineData("blocking")]
    [InlineData("(blocking)")]
    public void ASearchForBlocking_ListsTheBlockedProcessReportsReadWithinTheFirstEight(string query)
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;

        var first = NamesOf(McpToolSearch.Render(tools, query, "names", 8));

        Assert.Contains("get_blocked_process_reports", first);
    }

    /// <summary>#11317: an underscore or a digit at a word's edge is part of the word. No Lite tool holds "get_wait_stats_" or
    /// "get_wait_stats2", so each finds nothing, where a word trimmed to "get_wait_stats" would list get_wait_stats.</summary>
    [Theory]
    [InlineData("get_wait_stats_")]
    [InlineData("get_wait_stats2")]
    public void AnUnderscoreOrDigitAtAWordsEdge_StaysInTheWord(string query)
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;

        using var answer = JsonDocument.Parse(McpToolSearch.Render(tools, query, "names", null));

        Assert.Equal("no_match", answer.RootElement.GetProperty("status").GetString());
    }

    /// <summary>#11237: a query with no letter, digit or underscore in it has no words, so it is answered exactly as an empty query.</summary>
    [Theory]
    [InlineData("?")]
    [InlineData("(), ;")]
    [InlineData("?! ... --")]
    public void AQueryOfOnlyPunctuation_IsAnsweredAsAnEmptyQuery(string query)
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;

        var answer = McpToolSearch.Render(tools, query, "names", null);

        using var document = JsonDocument.Parse(answer);
        Assert.Equal("error", document.RootElement.GetProperty("status").GetString());
        Assert.Equal(McpToolSearch.Render(tools, string.Empty, "names", null), answer);
    }

    /// <summary>#11467: over Lite's real tools, the query equal to a tool's whole name lists that tool first, even where other tool names
    /// start with it. The rule is the shared rank in Darling.Tests.McpToolSearchTests.</summary>
    [Fact]
    public void EveryToolNameAsTheQuery_ListsThatToolFirst()
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;
        var names = tools.Select(t => t.ProtocolTool.Name).Where(n => n != McpToolSearch.ToolName).ToArray();
        Assert.True(names.Length > 80, "the registered tool set should be the full Lite surface");

        foreach (var name in names)
        {
            var answer = NamesOf(McpToolSearch.Render(tools, name, "names", 1));
            Assert.True(answer.SequenceEqual(new[] { name }), $"query {name} at limit 1 answered {string.Join(", ", answer)}");
        }
    }

    [Fact]
    public async Task WithWritesOn_TheWriteToolsAreNamed()
    {
        using var server = await McpWritePolicyTests.BuildServer(allowWrites: true);

        Assert.Contains("mute_analysis_finding", await FoundAsync(server, "mute_analysis_finding"));
    }

    /// <summary>The worst case on Lite's real tools: <c>full</c> at its cap, for every tool's own name and for words that match many
    /// tools, stays inside the budget the read tools keep to.</summary>
    [Fact]
    public void Full_AtItsCap_OverTheRealRegisteredTools_StaysInsideTheResponseBudget()
    {
        var tools = McpToolsListBudgetTests.BuildServedTools().Tools;
        Assert.True(tools.Count > 80, "the registered tool set should be the full Lite surface");

        var queries = tools.Select(t => t.ProtocolTool.Name).Concat(new[] { "get", "stats", "wait", "query", "server", "e" }).Distinct().ToArray();
        var largest = 0;
        foreach (var query in queries)
        {
            var bytes = Encoding.UTF8.GetByteCount(McpToolSearch.Render(tools, query, "full", McpToolSearch.MaxFullLimit));
            largest = Math.Max(largest, bytes);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"find_tools query \"{query}\" at full answers {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0} budget");
        }

        Assert.True(largest > 4_000, "the largest full answer is small, so the registered tools did not carry their schemas");
    }
}
