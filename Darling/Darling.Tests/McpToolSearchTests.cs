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
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9388 <c>find_tools</c> on Darling. The match, rank and render rules run on the shared <see cref="McpToolSearch"/> over small
/// hand-built tools. The served-set rule runs through the host's own transport: a request is searched over the tools ITS
/// <c>tools/list</c> serves, so a tool that a token's policy or a write switch leaves out is never named. Lite's twin is
/// <c>Lite.Tests.McpToolSearchTests</c>.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpToolSearchTests
{
    private static McpServerTool Tool(string name, string description) =>
        McpServerTool.Create(static (string server_name) => server_name, new McpServerToolCreateOptions { Name = name, Description = description, ReadOnly = true });

    private static JsonDocument Answer(IEnumerable<McpServerTool> served, string? query, string? detail = null, int? limit = null) =>
        JsonDocument.Parse(McpToolSearch.Render(served, query, detail, limit));

    private static string[] NamesOf(JsonDocument answer) =>
        answer.RootElement.GetProperty("tools").EnumerateArray()
            .Select(t => t.ValueKind == JsonValueKind.String ? t.GetString()! : t.GetProperty("name").GetString()!)
            .ToArray();

    private static string[] Notes(JsonDocument answer) =>
        answer.RootElement.TryGetProperty("notes", out var notes) ? notes.EnumerateArray().Select(n => n.GetString()!).ToArray() : Array.Empty<string>();

    [Fact]
    public void Rank_MoreWordsInTheNameFirst_ThenMoreInTheHead_ThenNameOrder()
    {
        var served = new[]
        {
            Tool("get_waiting_tasks", "Tasks waiting now. Includes wait and stats columns."),
            Tool("get_memory_stats", "Memory stats. Includes a wait column."),
            Tool("get_wait_stats", "Wait totals."),
            Tool("get_cpu_stats", "CPU stats."),
            Tool("get_cpu_stats_b", "CPU stats."),
            Tool("list_servers", "Lists servers."),
        };

        using var answer = Answer(served, "wait stats", "names");

        /* get_wait_stats has both words in its name. get_memory_stats has one in its name and both in its head. The two cpu tools have
           one word in the name, a whole part of it, and one in the head, so the name decides between them. get_waiting_tasks has one
           word in the name, only inside waiting, and both in its head, so by head count alone it would come before the cpu tools and tie
           get_memory_stats. The whole-part rule is what puts it after all of them (#11237). list_servers has neither. */
        Assert.Equal(new[] { "get_wait_stats", "get_memory_stats", "get_cpu_stats", "get_cpu_stats_b", "get_waiting_tasks" }, NamesOf(answer));
        Assert.Equal(5, answer.RootElement.GetProperty("matched").GetInt32());
    }

    [Fact]
    public void AToolMatchesOnAWordInItsDescription_WhenItsNameHasNone()
    {
        using var answer = Answer(new[] { Tool("get_x", "Reads the DEADLOCK graph."), Tool("get_y", "Reads something else.") }, "deadlock", "names");

        Assert.Equal(new[] { "get_x" }, NamesOf(answer));
    }

    [Fact]
    public void TheSearchToolIsNeverInItsOwnResults()
    {
        using var answer = Answer(new[] { Tool(McpToolSearch.ToolName, "Searches tools."), Tool("get_tools_used", "Tools used.") }, "tools", "names");

        Assert.Equal(new[] { "get_tools_used" }, NamesOf(answer));
    }

    [Fact]
    public void Names_Summaries_AndFull_CarryWhatTheyPromise()
    {
        var served = new[]
        {
            Tool("get_wait_stats", "Wait totals by type. A second sentence that a summary leaves out." + McpToolGuide.GuidePointer),
            Tool("get_guideless_wait", "Wait without a guide."),
            Tool("get_tool_guide", "Guides."),
        };

        using var names = Answer(served, "wait", "names");
        Assert.All(names.RootElement.GetProperty("tools").EnumerateArray(), t => Assert.Equal(JsonValueKind.String, t.ValueKind));

        using var summaries = Answer(served, "wait");
        Assert.Equal("summaries", summaries.RootElement.GetProperty("detail").GetString());
        var first = summaries.RootElement.GetProperty("tools").EnumerateArray().First(t => t.GetProperty("name").GetString() == "get_wait_stats");
        Assert.Equal("Wait totals by type.", first.GetProperty("summary").GetString());

        using var full = Answer(served, "wait", "full");
        var entries = full.RootElement.GetProperty("tools").EnumerateArray().ToDictionary(t => t.GetProperty("name").GetString()!);
        var guided = entries["get_wait_stats"];
        /* The head, without the pointer the served description adds, and the registered tool's own schema and hints. */
        Assert.Equal("Wait totals by type. A second sentence that a summary leaves out.", guided.GetProperty("description").GetString());
        Assert.True(guided.GetProperty("input_schema").GetProperty("properties").TryGetProperty("server_name", out _));
        Assert.True(guided.GetProperty("annotations").GetProperty("readOnlyHint").GetBoolean());
        Assert.True(guided.GetProperty("has_reading_guide").GetBoolean());
        Assert.False(entries["get_guideless_wait"].TryGetProperty("has_reading_guide", out _));
    }

    [Fact]
    public void Limit_DefaultsTo20_AndAValueOutOfRangeIsCutAndSaid()
    {
        var served = Enumerable.Range(0, 70).Select(i => Tool($"get_probe_{i:D2}", "A probe.")).ToArray();

        using var byDefault = Answer(served, "probe", "names");
        Assert.Equal(McpToolSearch.DefaultLimit, NamesOf(byDefault).Length);
        Assert.Equal(70, byDefault.RootElement.GetProperty("matched").GetInt32());

        using var tooMany = Answer(served, "probe", "names", 500);
        Assert.Equal(McpToolSearch.MaxLimit, NamesOf(tooMany).Length);
        Assert.NotEmpty(Notes(tooMany));

        using var tooManyFull = Answer(served, "probe", "full", 99);
        Assert.Equal(McpToolSearch.MaxFullLimit, NamesOf(tooManyFull).Length);
        Assert.NotEmpty(Notes(tooManyFull));

        using var fullByDefault = Answer(served, "probe", "full");
        Assert.Equal(McpToolSearch.MaxFullLimit, NamesOf(fullByDefault).Length);

        using var none = Answer(served, "probe", "names", 0);
        Assert.Single(NamesOf(none));
        Assert.NotEmpty(Notes(none));

        using var exact = Answer(served, "probe", "names", 7);
        Assert.Equal(7, NamesOf(exact).Length);

        /* #13734: any word matches, so more words can only find more tools. */
        Assert.DoesNotContain(Notes(exact), n => n.Contains("Add words", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("names", 51)]
    [InlineData("full", 11)]
    [InlineData("summaries", 0)]
    public void ALimitOutOfRange_IsRefusedByTheTool_WithTheSharedEnvelope(string detail, int limit)
    {
        /* The refusal comes before the request's server is read, so no host is needed. */
        using var answer = JsonDocument.Parse(DarlingMcpToolSearchTools.FindTools(null!, "wait", detail, limit));

        Assert.Equal("limit", answer.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
    }

    [Fact]
    public void ANoMatchAndAnEmptyQuery_AreAnsweredNotThrown()
    {
        var served = new[] { Tool("get_wait_stats", "Wait totals.") };

        using var noMatch = Answer(served, "zzzz");
        Assert.Equal("no_match", noMatch.RootElement.GetProperty("status").GetString());
        Assert.Equal(0, noMatch.RootElement.GetProperty("matched").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(noMatch.RootElement.GetProperty("message").GetString()));

        foreach (var query in new string?[] { null, "", "  ,  " })
        {
            using var empty = Answer(served, query);
            Assert.Equal("error", empty.RootElement.GetProperty("status").GetString());
        }

        using var unknownDetail = Answer(served, "wait", "everything");
        Assert.Equal("summaries", unknownDetail.RootElement.GetProperty("detail").GetString());
        Assert.NotEmpty(Notes(unknownDetail));
    }

    /// <summary>#11237: punctuation on either end of a query word is not part of it, so a question passed as typed answers the same tools
    /// in the same order as its bare words. An underscore stays, so a tool name still matches whole.</summary>
    [Theory]
    [InlineData("PerfCast?", "perfcast")]
    [InlineData("perfcast.", "perfcast")]
    [InlineData("(perfcast)", "perfcast")]
    [InlineData("(blocking)", "blocking")]
    [InlineData("blocking?", "blocking")]
    [InlineData("\"get_wait_stats\",", "get_wait_stats")]
    [InlineData("what is (blocking)?", "what is blocking")]
    public void AQueryWordWithPunctuationOnIt_AnswersTheSameToolsInTheSameOrderAsTheBareWord(string punctuated, string bare)
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();

        using var plain = JsonDocument.Parse(McpToolSearch.Render(tools, bare, "names", McpToolSearch.MaxLimit, null, DarlingMcpToolSearchTools.FeatureNames));
        using var typed = JsonDocument.Parse(McpToolSearch.Render(tools, punctuated, "names", McpToolSearch.MaxLimit, null, DarlingMcpToolSearchTools.FeatureNames));

        Assert.NotEmpty(NamesOf(plain));
        Assert.Equal(NamesOf(plain), NamesOf(typed));
        Assert.Equal(plain.RootElement.GetProperty("matched").GetInt32(), typed.RootElement.GetProperty("matched").GetInt32());
    }

    /// <summary>#11317: an underscore or a digit at a word's edge is part of the word. "get_" lists only the tool whose name holds "get_",
    /// not widgetry, which a word trimmed to "get" would list too, and "v2" lists only the tool whose name holds "v2", not xv_vacuum,
    /// which a word trimmed to "v" would list too.</summary>
    [Theory]
    [InlineData("get_", "get_alpha")]
    [InlineData("v2", "xv2_stats")]
    public void AnUnderscoreOrDigitAtAWordsEdge_StaysInTheWord(string query, string only)
    {
        var served = new[]
        {
            Tool("get_alpha", "Alpha totals."),
            Tool("widgetry", "Gadget totals."),
            Tool("xv2_stats", "Version totals."),
            Tool("xv_vacuum", "Vacuum totals."),
        };

        using var answer = Answer(served, query, "names");

        Assert.Equal(new[] { only }, NamesOf(answer));
    }

    /// <summary>#11237: a query with no letter, digit or underscore in it has no words, so it is answered exactly as an empty query.</summary>
    [Theory]
    [InlineData("?")]
    [InlineData("(), ;")]
    [InlineData("?! ... --")]
    public void AQueryOfOnlyPunctuation_IsAnsweredAsAnEmptyQuery(string query)
    {
        var served = new[] { Tool("get_wait_stats", "Wait totals.") };

        using var answer = Answer(served, query);

        Assert.Equal("error", answer.RootElement.GetProperty("status").GetString());
        Assert.Equal(McpToolSearch.Render(served, string.Empty, null, null), McpToolSearch.Render(served, query, null, null));
    }

    /// <summary>#11237: a feature word that is also part of the tool's own name counts once, not as a feature hit and again as a name
    /// hit. a_zeta_alpha answers to zeta and holds zeta and alpha in its name, so for "zeta alpha beta" it has two hits. The tool with
    /// alpha and beta as whole parts of its name also has two, and its two whole parts put it first.</summary>
    [Fact]
    public void AFeatureWordThatIsAlsoPartOfTheToolsName_CountsOnce()
    {
        var features = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal) { ["a_zeta_alpha"] = new[] { "zeta" } };
        var served = new[] { Tool("a_zeta_alpha", "A tool."), Tool("b_alpha_beta_gamma", "A tool.") };

        using var answer = JsonDocument.Parse(McpToolSearch.Render(served, "zeta alpha beta", "names", null, null, features));

        Assert.Equal(new[] { "b_alpha_beta_gamma", "a_zeta_alpha" }, NamesOf(answer));
    }

    /// <summary>#9584: stateless HTTP gives the service no session to push <c>tools/list_changed</c> on, so a client that connected
    /// before an upgrade keeps its old list. Every answer that names tools, or says none match, carries one plain note that a tool
    /// named here which the client cannot call needs a reconnect. The shared note names no SKU's way round it. The empty-query error
    /// names no tools and carries no note.</summary>
    [Theory]
    [InlineData("names")]
    [InlineData("summaries")]
    [InlineData("full")]
    public void EveryAnswer_WithAMatchOrWithNone_CarriesOneReconnectNote_AtEveryDetailLevel(string detail)
    {
        var served = new[] { Tool("get_wait_stats", "Wait totals.") };

        foreach (var query in new[] { "wait", "zzzz" })
        {
            using var answer = Answer(served, query, detail);

            var note = Assert.Single(Notes(answer), n => n.Contains("reconnect", StringComparison.OrdinalIgnoreCase));
            Assert.Contains("connects", note, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("call_tool", note, StringComparison.Ordinal);
        }

        using var empty = Answer(served, "  ,  ", detail);
        Assert.Equal("error", empty.RootElement.GetProperty("status").GetString());
        Assert.Empty(Notes(empty));
    }

    [Fact]
    public void Full_StaysInsideTheResponseBudget_AndNamesWhatDidNotFit()
    {
        var big = new string('x', 6_000);
        var served = Enumerable.Range(0, 10).Select(i => Tool($"get_big_{i}", $"Big tool {i}. {big}")).ToArray();

        var text = McpToolSearch.Render(served, "big", "full", 10, DarlingMcpToolSearchTools.LeanReconnectSentence);

        Assert.True(Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes, "the answer is over the response budget");
        using var answer = JsonDocument.Parse(text);
        var returned = NamesOf(answer);
        var deferred = answer.RootElement.GetProperty("deferred").EnumerateArray().Select(d => d.GetString()!).ToArray();
        Assert.NotEmpty(returned);
        Assert.NotEmpty(deferred);
        Assert.Equal(10, returned.Length + deferred.Length);
    }

    /// <summary>The worst case on the real tools: <c>full</c> at its cap, for every registered tool's own name and for words that match
    /// many tools, stays inside the budget the read tools keep to.</summary>
    [Fact]
    public void Full_AtItsCap_OverTheRealRegisteredTools_StaysInsideTheResponseBudget()
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();
        Assert.True(tools.Count > 200, "the registered tool set should be the full Darling surface");

        var queries = tools.Select(t => t.ProtocolTool.Name).Concat(new[] { "get", "stats", "wait", "query", "server", "e" }).Distinct().ToArray();
        var largest = 0;
        foreach (var query in queries)
        {
            var bytes = Encoding.UTF8.GetByteCount(McpToolSearch.Render(tools, query, "full", McpToolSearch.MaxFullLimit, DarlingMcpToolSearchTools.LeanReconnectSentence));
            largest = Math.Max(largest, bytes);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"find_tools query \"{query}\" at full answers {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0} budget");
        }

        Assert.True(largest > 4_000, "the largest full answer is small, so the registered tools did not carry their schemas");
    }

    /* ----------------- a query equal to a tool's whole name lists that tool first (#11467) ----------------- */

    /// <summary>The shape of the real get_blocking family: three siblings start with the exact name and two of them name get_blocking in
    /// their descriptions, so on head hits alone the exact tool sorts third.</summary>
    private static McpServerTool[] BlockingFamily() => new[]
    {
        Tool("get_blocking_plan_xml", "Plan XML for a blocking event. Pass the event id that get_blocking lists."),
        Tool("get_blocking_stats", "Blocking totals. Start from get_blocking to see the events."),
        Tool("get_blocking", "Blocked process reports."),
        Tool("get_blocking_trend", "Blocking over time."),
        Tool("list_servers", "Lists servers."),
    };

    [Fact]
    public void AQueryEqualToAWholeToolName_ListsThatToolFirst_AheadOfTheToolsWhoseNamesStartWithIt()
    {
        using var answer = Answer(BlockingFamily(), "get_blocking", "names");

        /* The exact tool first, then the siblings in the order they had before: more head hits first, then name order. */
        Assert.Equal(new[] { "get_blocking", "get_blocking_plan_xml", "get_blocking_stats", "get_blocking_trend" }, NamesOf(answer));
    }

    [Fact]
    public void AQueryEqualToAWholeToolName_AtLimitOne_ReturnsThatTool()
    {
        using var answer = Answer(BlockingFamily(), "get_blocking", "names", 1);

        Assert.Equal(new[] { "get_blocking" }, NamesOf(answer));
        Assert.Equal(4, answer.RootElement.GetProperty("matched").GetInt32());
    }

    [Theory]
    [InlineData("GET_Blocking")]
    [InlineData("(get_blocking)")]
    [InlineData("get_blocking?")]
    public void TheWholeNameMatch_IgnoresCaseAndPunctuationAtTheWordsEdge(string query)
    {
        using var answer = Answer(BlockingFamily(), query, "names", 1);

        Assert.Equal(new[] { "get_blocking" }, NamesOf(answer));
    }

    /// <summary>A prefix that is no tool's whole name has no exact tool, so the order is the one the rank rules gave: the siblings that
    /// name get_blocking in their descriptions hold the query as a head hit and come first.</summary>
    [Fact]
    public void AQueryThatIsAPrefixAndNoWholeName_KeepsTheRankRulesOrder()
    {
        using var answer = Answer(BlockingFamily(), "get_block", "names");

        Assert.Equal(new[] { "get_blocking_plan_xml", "get_blocking_stats", "get_blocking", "get_blocking_trend" }, NamesOf(answer));
    }

    /// <summary>A query of several words has no whole name to match, so the exact name does not move a tool there.</summary>
    [Fact]
    public void AQueryOfSeveralWords_IsRankedAsBefore_EvenWhenOneWordIsAWholeName()
    {
        using var answer = Answer(BlockingFamily(), "get_blocking trend", "names");

        Assert.Equal("get_blocking_trend", NamesOf(answer)[0]);
    }

    /// <summary>On the real tools: get_blocking at limit 1 is get_blocking, and at the default limit it heads the list with its siblings
    /// after it in the order they had.</summary>
    [Fact]
    public void OverTheRealTools_GetBlocking_ListsGetBlockingFirst_ThenItsSiblingsInTheirOrder()
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();

        using var one = JsonDocument.Parse(McpToolSearch.Render(tools, "get_blocking", "names", 1, null, DarlingMcpToolSearchTools.FeatureNames));
        Assert.Equal(new[] { "get_blocking" }, NamesOf(one));

        using var all = JsonDocument.Parse(McpToolSearch.Render(tools, "get_blocking", "names", null, null, DarlingMcpToolSearchTools.FeatureNames));
        var family = NamesOf(all).Where(n => n.StartsWith("get_blocking", StringComparison.Ordinal)).ToArray();
        Assert.Equal(new[] { "get_blocking", "get_blocking_plan_xml", "get_blocking_stats", "get_blocking_trend" }, family);
        Assert.Equal("get_blocking", NamesOf(all)[0]);
    }

    /// <summary>For every served tool, the query equal to its name lists it first, at every detail level.</summary>
    [Fact]
    public void OverTheRealTools_EveryToolNameAsTheQuery_ListsThatToolFirst()
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();
        var names = tools.Select(t => t.ProtocolTool.Name).Where(n => n != McpToolSearch.ToolName).ToArray();
        Assert.True(names.Length > 200, "the registered tool set should be the full Darling surface");

        foreach (var name in names)
        {
            foreach (var detail in new[] { "names", "summaries" })
            {
                using var answer = JsonDocument.Parse(McpToolSearch.Render(tools, name, detail, 1, null, DarlingMcpToolSearchTools.FeatureNames));
                Assert.True(NamesOf(answer).SequenceEqual(new[] { name }), $"query {name} at {detail} limit 1 answered {string.Join(", ", NamesOf(answer))}");
            }
        }
    }

    /// <summary>The queries that answered well before keep their answers over the real tools: perfcast and its punctuated form list the
    /// projection read first and the same tools, (blocking) answers as blocking, perfcast maintenance lists the maintenance read first,
    /// and a query of only punctuation is the empty-query answer.</summary>
    [Fact]
    public void TheQueriesThatAlreadyAnsweredWell_KeepTheirAnswers()
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();

        string[] Names(string query) =>
            NamesOf(JsonDocument.Parse(McpToolSearch.Render(tools, query, "names", McpToolSearch.MaxLimit, null, DarlingMcpToolSearchTools.FeatureNames)));

        var perfcast = Names("perfcast");
        Assert.Equal("get_headroom_projection", perfcast[0]);
        Assert.Equal(perfcast, Names("PerfCast?"));
        Assert.Equal(Names("blocking"), Names("(blocking)"));
        Assert.Contains("get_blocking", Names("(blocking)"));
        Assert.Equal("get_maintenance_jobs", Names("perfcast maintenance")[0]);

        var empty = McpToolSearch.Render(tools, string.Empty, "names", null, null, DarlingMcpToolSearchTools.FeatureNames);
        Assert.Equal(empty, McpToolSearch.Render(tools, "?!", "names", null, null, DarlingMcpToolSearchTools.FeatureNames));
    }

    /// <summary>D6 lockstep, on the registered tool object (no source text): the name, description and parameters come from the shared
    /// constants, and the request's <c>McpServer</c> is not a parameter a client sees. Lite's twin test asserts the same values.</summary>
    [Fact]
    public void TheRegisteredTool_HasTheSharedNameDescriptionAndParameters()
    {
        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();
        var tool = tools.Single(t => t.ProtocolTool.Name == McpToolSearch.ToolName).ProtocolTool;

        Assert.Equal(McpToolSearchToolText.Description, tool.Description);
        var properties = tool.InputSchema.GetProperty("properties");
        Assert.Equal(new[] { "detail", "limit", "query" }, properties.EnumerateObject().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray());
        Assert.Equal(McpToolSearchToolText.QueryParameter, properties.GetProperty("query").GetProperty("description").GetString());
        Assert.Equal(McpToolSearchToolText.DetailParameter, properties.GetProperty("detail").GetProperty("description").GetString());
        Assert.Equal(McpToolSearchToolText.LimitParameter, properties.GetProperty("limit").GetProperty("description").GetString());
        Assert.Equal(new[] { "query" }, tool.InputSchema.GetProperty("required").EnumerateArray().Select(r => r.GetString()).ToArray());
    }

    /* ----------------- the served-set rule, through the host's own transport ----------------- */

    /// <summary>The tool names the <c>find_tools</c> answer for one query names, for the token presented.</summary>
    private static async Task<string[]> FoundAsync(Microsoft.AspNetCore.TestHost.TestServer server, string? bearer, string query, string path = "/")
    {
        var (status, body) = await DarlingMcpWritePolicyTests.ToolsCallAsync(
            server, McpToolSearch.ToolName, JsonSerializer.Serialize(new { query, detail = "names", limit = 50 }), bearer, path);
        Assert.Equal(200, status);
        var dataLine = body.Split('\n').FirstOrDefault(l => l.StartsWith("data:", StringComparison.Ordinal));
        using var response = JsonDocument.Parse(dataLine is null ? body : dataLine["data:".Length..].Trim());
        var result = response.RootElement.GetProperty("result");
        Assert.False(result.TryGetProperty("isError", out var isError) && isError.GetBoolean(), "find_tools answered as an error: " + body);
        using var answer = JsonDocument.Parse(result.GetProperty("content")[0].GetProperty("text").GetString()!);
        return answer.RootElement.TryGetProperty("tools", out var found)
            ? found.EnumerateArray().Select(t => t.GetString()!).ToArray()
            : Array.Empty<string>();
    }

    [Fact]
    public async Task ANamedToken_NeverSeesAToolItsPolicyDrops_ThroughFindTools()
    {
        const string operatorToken = "operator-token-value-aaaaaaaaaaaa-1";
        const string agentToken = "agent-token-value-bbbbbbbbbbbbbbb-2";
        var mcp = new McpConfig
        {
            AllowWrites = true,
            Tokens = new List<McpTokenEntry>
            {
                new() { Name = "ops-lead", Token = operatorToken, Role = "operator" },
                new() { Name = "triage-bot", Token = agentToken, Role = "agent" },
            },
        };
        var legacy = DarlingMcpWritePolicy.ResolveForStart(mcp, "", out _);
        var tokens = DarlingMcpTokenSet.Resolve(mcp, "", legacy, null);
        using var server = await DarlingMcpWritePolicyTests.BuildServer(mcp, "", tokens: tokens);

        var (_, operatorList) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, operatorToken);
        var (_, agentList) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, agentToken);
        var operatorTools = DarlingMcpWritePolicyTests.ToolsOf(operatorList).Keys.ToHashSet(StringComparer.Ordinal);
        var agentTools = DarlingMcpWritePolicyTests.ToolsOf(agentList).Keys.ToHashSet(StringComparer.Ordinal);
        var dropped = operatorTools.Except(agentTools).OrderBy(n => n, StringComparer.Ordinal).Take(6).ToArray();
        Assert.NotEmpty(dropped);

        foreach (var tool in dropped)
        {
            Assert.Contains(tool, await FoundAsync(server, operatorToken, tool));
            Assert.DoesNotContain(tool, await FoundAsync(server, agentToken, tool));
        }

        /* Every name an answer carries is a tool that caller's own tools/list serves. */
        foreach (var query in new[] { "create", "delete", "update", "get", "alert" })
        {
            Assert.All(await FoundAsync(server, agentToken, query), name => Assert.Contains(name, agentTools));
            Assert.All(await FoundAsync(server, operatorToken, query), name => Assert.Contains(name, operatorTools));
        }
    }

    [Fact]
    public async Task WithTheWriteSwitchesOff_NoWriteToolIsNamed_AndTheReadsAre()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var writes = DarlingMcpWritePolicy.WriteTools.OrderBy(n => n, StringComparer.Ordinal).Take(8).ToArray();
        Assert.NotEmpty(writes);
        foreach (var write in writes)
        {
            Assert.DoesNotContain(write, await FoundAsync(server, null, write));
        }

        Assert.Contains("list_servers", await FoundAsync(server, null, "list_servers"));
        Assert.DoesNotContain(McpToolSearch.ToolName, await FoundAsync(server, null, McpToolSearch.ToolName));
    }

    [Fact]
    public async Task WithWritesOn_TheWriteToolsAreNamed()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowWrites = true }, DarlingMcpWritePolicyTests.Token);

        Assert.Contains("create_mute_rule", await FoundAsync(server, DarlingMcpWritePolicyTests.Token, "create_mute_rule"));
    }

    /// <summary>The notes the <c>find_tools</c> answer for one query carries, through the host's own transport at the path given.</summary>
    private static async Task<string[]> NotesFromAsync(Microsoft.AspNetCore.TestHost.TestServer server, string query, string path)
    {
        var (status, body) = await DarlingMcpWritePolicyTests.ToolsCallAsync(
            server, McpToolSearch.ToolName, JsonSerializer.Serialize(new { query, detail = "names", limit = 50 }), null, path);
        Assert.Equal(200, status);
        var dataLine = body.Split('\n').FirstOrDefault(l => l.StartsWith("data:", StringComparison.Ordinal));
        using var response = JsonDocument.Parse(dataLine is null ? body : dataLine["data:".Length..].Trim());
        var result = response.RootElement.GetProperty("result");
        Assert.False(result.TryGetProperty("isError", out var isError) && isError.GetBoolean(), "find_tools answered as an error: " + body);
        using var answer = JsonDocument.Parse(result.GetProperty("content")[0].GetProperty("text").GetString()!);
        return Notes(answer);
    }

    /// <summary>#9584: on <c>/lean</c>, the one path that serves <c>call_tool</c>, Darling's note adds the way round a stale tool list that
    /// path has: <c>call_tool</c> runs a read tool without a reconnect, and a tool that writes, which <c>call_tool</c> refuses, still needs
    /// one. On <c>/</c>, where <c>call_tool</c> is not served, the note does not offer it. <c>/core</c> serves no <c>find_tools</c>. With a match
    /// and with none.</summary>
    [Theory]
    [InlineData("list_servers", "/", false)]
    [InlineData("zzzzqq", "/", false)]
    [InlineData("list_servers", "/lean", true)]
    [InlineData("zzzzqq", "/lean", true)]
    public async Task TheAnswer_CarriesOneReconnectNote_ThatOffersCallToolOnlyWhereItIsServed(string query, string path, bool servesCallTool)
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var notes = await NotesFromAsync(server, query, path);

        var note = Assert.Single(notes, n => n.Contains("reconnect", StringComparison.OrdinalIgnoreCase));
        if (servesCallTool)
        {
            Assert.Contains("call_tool runs a read tool", note, StringComparison.Ordinal);
            Assert.Contains("A tool that writes is not run there and still needs the client to reconnect", note, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("call_tool", note, StringComparison.Ordinal);
        }
    }

    /// <summary>#11219: the feature's release name lists the read that makes the projection first, ahead of the tools with perfcast in
    /// their names, with the write switches off and with them on (where the PerfCast write tools are served too).</summary>
    [Fact]
    public async Task APerfCastQuery_ListsTheProjectionReadFirst_WithWritesOffAndOn()
    {
        using var readsOnly = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");
        var found = await FoundAsync(readsOnly, null, "perfcast");
        Assert.Equal("get_headroom_projection", found.FirstOrDefault());

        using var withWrites = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowWrites = true }, DarlingMcpWritePolicyTests.Token);
        var foundWithWrites = await FoundAsync(withWrites, DarlingMcpWritePolicyTests.Token, "PerfCast");
        Assert.Contains("save_perfcast_projection", foundWithWrites);
        Assert.Equal("get_headroom_projection", foundWithWrites.FirstOrDefault());
    }

    /// <summary>#11219: every served PerfCast read answers to the feature name: the projection, the saved projections, the maintenance job
    /// tags it projects and the change watches that list its applied changes.</summary>
    [Fact]
    public async Task APerfCastQuery_ListsEveryServedPerfCastRead()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var found = await FoundAsync(server, null, "perfcast");

        foreach (var read in new[] { "get_headroom_projection", "get_saved_perfcast_projections", "get_maintenance_jobs", "get_change_watches" })
        {
            Assert.Contains(read, found);
        }
    }

    /// <summary>#11219: a query that names a PerfCast read lists that read first. perfcast counts as one word in get_headroom_projection's
    /// name, and get_saved_perfcast_projections has all four words in its own.</summary>
    [Fact]
    public async Task AQueryNamingAPerfCastRead_ListsThatReadFirst()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var found = await FoundAsync(server, null, "get saved perfcast projections");

        Assert.Equal("get_saved_perfcast_projections", found.FirstOrDefault());
        Assert.Contains("get_headroom_projection", found);
    }

    /// <summary>#11237: the feature tier decides when the sums and the whole name parts tie. "perfcast projection" gives
    /// get_headroom_projection one feature hit and one name hit, and a_perfcast_projection two name hits, one of them on the feature
    /// name, which counts for no whole part. The sums tie at 2 and each has one whole part, so only the feature tier puts
    /// get_headroom_projection first, ahead of a name that sorts before it. Without the feature names the other tool is first.</summary>
    [Fact]
    public void WhenTheSumAndTheWholeNamePartsTie_TheToolTheFeatureNameCountsForComesFirst()
    {
        var served = new[] { Tool("a_perfcast_projection", "Projects."), Tool("get_headroom_projection", "Projects.") };

        using var named = JsonDocument.Parse(McpToolSearch.Render(served, "perfcast projection", "names", null, null, DarlingMcpToolSearchTools.FeatureNames));
        using var plain = Answer(served, "perfcast projection", "names");

        Assert.Equal(new[] { "get_headroom_projection", "a_perfcast_projection" }, NamesOf(named));
        Assert.Equal(new[] { "a_perfcast_projection", "get_headroom_projection" }, NamesOf(plain));
    }

    /// <summary>#11237: with writes on, "perfcast projection" lists get_headroom_projection ahead of save_perfcast_projection, the order
    /// docs/mcp-server.md gives as its example: the feature name is not a whole name part on either tool, projection is one on both, and
    /// the feature tier then names the read.</summary>
    [Fact]
    public async Task WithWritesOn_PerfCastProjection_ListsTheProjectionReadAheadOfTheSaveWrite()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowWrites = true }, DarlingMcpWritePolicyTests.Token);

        var found = await FoundAsync(server, DarlingMcpWritePolicyTests.Token, "perfcast projection");

        Assert.Equal("get_headroom_projection", found.FirstOrDefault());
        Assert.True(Array.IndexOf(found, "get_headroom_projection") < Array.IndexOf(found, "save_perfcast_projection"));
    }

    /// <summary>#11237: "perfcast maintenance" names the maintenance read. maintenance is a whole part of get_maintenance_jobs, so that
    /// read comes before get_headroom_projection, whose only hit is the feature name, though the sums tie at 1.</summary>
    [Fact]
    public async Task APerfCastQueryWithAWordThatIsAWholeNamePart_ListsTheToolWithThatNamePartFirst()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var found = await FoundAsync(server, null, "perfcast maintenance");

        Assert.Equal("get_maintenance_jobs", found.FirstOrDefault());
        Assert.Contains("get_headroom_projection", found);
    }

    /// <summary>#11237: set_maintenance_job and remove_maintenance_job name PerfCast in their descriptions, so with writes on they answer
    /// to the feature name, and are absent with the write switches off.</summary>
    [Fact]
    public async Task APerfCastQuery_ListsTheMaintenanceJobWrites_OnlyWithWritesOn()
    {
        using var withWrites = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowWrites = true }, DarlingMcpWritePolicyTests.Token);
        var foundWithWrites = await FoundAsync(withWrites, DarlingMcpWritePolicyTests.Token, "perfcast");
        Assert.Contains("set_maintenance_job", foundWithWrites);
        Assert.Contains("remove_maintenance_job", foundWithWrites);

        using var readsOnly = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");
        var foundReadsOnly = await FoundAsync(readsOnly, null, "perfcast");
        Assert.DoesNotContain("set_maintenance_job", foundReadsOnly);
        Assert.DoesNotContain("remove_maintenance_job", foundReadsOnly);
    }

    /// <summary>#11219: with writes on, a query that names a PerfCast write lists that write first, ahead of get_headroom_projection and
    /// of the PerfCast tools whose names hold the same words inside longer ones (save inside saved, projection inside projections).</summary>
    [Theory]
    [InlineData("save perfcast projection", "save_perfcast_projection")]
    [InlineData("record perfcast applied change", "record_perfcast_applied_change")]
    [InlineData("remove perfcast applied change", "remove_perfcast_applied_change")]
    public async Task WithWritesOn_AQueryNamingAPerfCastWrite_ListsThatWriteFirst(string query, string write)
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowWrites = true }, DarlingMcpWritePolicyTests.Token);

        var found = await FoundAsync(server, DarlingMcpWritePolicyTests.Token, query);

        Assert.Equal(write, found.FirstOrDefault());
        Assert.Contains("get_headroom_projection", found);
    }

    /// <summary>#11219: the feature names move no answer for a query without a feature word. headroom still lists the projection read
    /// first. perf, a part of the feature name, ranks nothing by it, and projection, whose answer holds get_headroom_projection, lists the
    /// same tools in the same order over every registered tool with and without the feature names.</summary>
    [Fact]
    public async Task OtherQueries_AnswerAsWithoutTheFeatureNames()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");
        Assert.Equal("get_headroom_projection", (await FoundAsync(server, null, "headroom")).FirstOrDefault());

        var (tools, _, _) = McpToolsListBudgetTests.BuildServedTools();
        foreach (var query in new[] { "perf", "projection" })
        {
            using var plain = Answer(tools, query, "names", McpToolSearch.MaxLimit);
            using var named = JsonDocument.Parse(McpToolSearch.Render(tools, query, "names", McpToolSearch.MaxLimit, null, DarlingMcpToolSearchTools.FeatureNames));
            Assert.NotEmpty(NamesOf(plain));
            Assert.Equal(NamesOf(plain), NamesOf(named));
        }

        using var projection = Answer(tools, "projection", "names", McpToolSearch.MaxLimit);
        Assert.Contains("get_headroom_projection", NamesOf(projection));
    }

    [Fact]
    public async Task TheTool_IsServedWithTheReadOnlyHint()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), "");

        var (_, body) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, null);
        var tool = DarlingMcpWritePolicyTests.ToolsOf(body)[McpToolSearch.ToolName];

        Assert.True(tool.GetProperty("annotations").GetProperty("readOnlyHint").GetBoolean());
        Assert.False(tool.GetProperty("inputSchema").GetProperty("properties").TryGetProperty("server", out _));
    }
}
