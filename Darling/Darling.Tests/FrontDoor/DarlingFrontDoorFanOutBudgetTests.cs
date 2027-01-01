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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.FrontDoor;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests.FrontDoor;

/// <summary>
/// The fan-out envelope is held to the response budget (#9989). Each store holds its own reply to <see cref="McpResponseBudget.DefaultBytes"/>,
/// and a read that names no store answers every store's reply together, so the envelope itself is held the same way: entries in store order
/// while the envelope fits, a short entry for a store whose reply does not fit, and a note on the envelope that names it. The stores here are
/// fake replies of a set size, asked through <see cref="DarlingFrontDoorFanOut.RunAsync"/>.
/// </summary>
public sealed class DarlingFrontDoorFanOutBudgetTests
{
    private const string Tool = "get_probe";

    private static readonly int Budget = McpResponseBudget.DefaultBytes;

    /// <summary>A store reply of exactly <paramref name="bytes"/> UTF-8 bytes, JSON the way a store tool answers.</summary>
    private static string ReplyOf(int bytes)
    {
        const string head = "{\"status\":\"ok\",\"pad\":\"";
        const string tail = "\"}";
        return head + new string('x', bytes - head.Length - tail.Length) + tail;
    }

    private static int Bytes(string text) => Encoding.UTF8.GetByteCount(text);

    private static DarlingFrontDoorRouter.StoreOutcome Replied(string store, int bytes, bool isError = false) =>
        new(store, FakeFrontDoorPeers.Text(ReplyOf(bytes), isError), null);

    private static DarlingFrontDoorRouter.StoreOutcome Unavailable(string store, string message = "no answer") =>
        new(store, null, message);

    private static async Task<(CallToolResult Result, JsonObject Root, string Text)> RunAsync(params DarlingFrontDoorRouter.StoreOutcome[] outcomes)
    {
        var directory = new FakeFrontDoorDirectory(outcomes.Select(o => o.Store).ToArray());
        var byStore = outcomes.ToDictionary(o => o.Store, StringComparer.Ordinal);
        var result = await DarlingFrontDoorFanOut.RunAsync(Tool, directory.Stores, store => Task.FromResult(byStore[store]), CancellationToken.None);
        var text = FakeFrontDoorPeers.TextOf(result);
        return (result, Assert.IsType<JsonObject>(JsonNode.Parse(text)), text);
    }

    private static JsonObject EntryOf(JsonObject root, string store) =>
        root["stores"]!.AsArray().Select(n => n!.AsObject()).Single(e => (string?)e["store"] == store);

    private static bool IsCut(JsonObject entry) => entry["budget_cut"]?.GetValue<bool>() == true;

    private static string[] StoresInOrder(JsonObject root) =>
        root["stores"]!.AsArray().Select(n => (string)n!["store"]!).ToArray();

    [Fact]
    public async Task ThreeRepliesAtSevenTenthsEach_FitTheBudget_AndTheCutStoresAreNamed()
    {
        var each = Budget * 7 / 10;
        var (result, root, text) = await RunAsync(Replied("use1", each), Replied("use2", each), Replied("use3", each));

        Assert.True(Bytes(text) <= Budget, $"the envelope is {Bytes(text)} bytes, over the {Budget}-byte budget");
        Assert.True(root["budget_truncated"]!.GetValue<bool>());
        Assert.Equal(new[] { "use1", "use2", "use3" }, StoresInOrder(root));

        var kept = EntryOf(root, "use1");
        Assert.False(IsCut(kept));
        Assert.NotNull(kept["result"]);
        Assert.False(kept["is_error"]!.GetValue<bool>());

        foreach (var store in new[] { "use2", "use3" })
        {
            var cut = EntryOf(root, store);
            Assert.True(IsCut(cut));
            Assert.Equal(each, cut["reply_bytes"]!.GetValue<int>());
            Assert.Null(cut["result"]);
            var message = (string)cut["message"]!;
            Assert.Contains(Tool, message, StringComparison.Ordinal);
            Assert.Contains($"store set to '{store}'", message, StringComparison.Ordinal);
        }

        var note = (string)root["budget_note"]!;
        Assert.Contains("use2", note, StringComparison.Ordinal);
        Assert.Contains("use3", note, StringComparison.Ordinal);
        Assert.DoesNotContain("use1", note, StringComparison.Ordinal);
        Assert.Contains(Tool, note, StringComparison.Ordinal);
        Assert.Contains("store set to that store", note, StringComparison.Ordinal);
        Assert.False(result.IsError);
    }

    [Fact]
    public async Task RepliesThatFitTogether_AreAllKept_WithNoTruncationKeys()
    {
        var (result, root, text) = await RunAsync(Replied("use1", 600), Replied("use2", 700), Replied("use3", 800));

        Assert.True(Bytes(text) <= Budget);
        Assert.Equal(new[] { "front_door", "tool", "stores" }, root.Select(p => p.Key).ToArray());
        Assert.Equal(new[] { "use1", "use2", "use3" }, StoresInOrder(root));
        foreach (var entry in root["stores"]!.AsArray().Select(n => n!.AsObject()))
        {
            Assert.False(IsCut(entry));
            Assert.Equal(new[] { "store", "is_error", "result" }, entry.Select(p => p.Key).ToArray());
        }

        Assert.False(result.IsError);
    }

    [Fact]
    public async Task AFirstReplyOverTheBudgetAlone_IsKept_AndEveryOtherStoreIsCutAndNamed()
    {
        var (result, root, text) = await RunAsync(Replied("use1", Budget + 8_000), Replied("use2", 20_000), Replied("use3", 100));

        Assert.True(Bytes(text) > Budget, "the first store alone is over the budget, so the envelope is too");
        Assert.True(root["budget_truncated"]!.GetValue<bool>());
        Assert.False(IsCut(EntryOf(root, "use1")));
        Assert.NotNull(EntryOf(root, "use1")["result"]);
        Assert.True(IsCut(EntryOf(root, "use2")));
        Assert.True(IsCut(EntryOf(root, "use3")), "nothing fits beside a reply that is over the budget, a small one included");

        var note = (string)root["budget_note"]!;
        Assert.Contains("use2", note, StringComparison.Ordinal);
        Assert.Contains("use3", note, StringComparison.Ordinal);
        Assert.Contains("over the budget on its own", note, StringComparison.Ordinal);
        Assert.False(result.IsError);
    }

    [Fact]
    public async Task ASmallerReplyAfterACutOne_StillFits_AndIsKept()
    {
        var each = Budget * 7 / 10;
        var (_, root, text) = await RunAsync(Replied("use1", each), Replied("use2", each), Replied("use3", 400));

        Assert.True(Bytes(text) <= Budget);
        Assert.False(IsCut(EntryOf(root, "use1")));
        Assert.True(IsCut(EntryOf(root, "use2")));
        Assert.False(IsCut(EntryOf(root, "use3")));
        Assert.NotNull(EntryOf(root, "use3")["result"]);

        var note = (string)root["budget_note"]!;
        Assert.Contains("use2", note, StringComparison.Ordinal);
        Assert.DoesNotContain("use3", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ACutStore_IsNotAFailure_ButEveryStoreFailingStillIs()
    {
        var each = Budget * 7 / 10;

        var (cutButFine, cutRoot, _) = await RunAsync(Replied("use1", each), Replied("use2", each));
        Assert.True(IsCut(EntryOf(cutRoot, "use2")));
        Assert.False(cutButFine.IsError);

        var (allFailed, failedRoot, _) = await RunAsync(Replied("use1", each, isError: true), Replied("use2", each, isError: true));
        Assert.True(IsCut(EntryOf(failedRoot, "use2")));
        Assert.True(allFailed.IsError, "every store failed, so the answer is an error whether or not a reply was cut");

        var (noneAnswered, _, _) = await RunAsync(Unavailable("use1"), Unavailable("use2"));
        Assert.True(noneAnswered.IsError);
    }

    [Fact]
    public async Task AnUnavailableStore_IsNeverCut_AndTheFirstReplyBehindItIsStillKept()
    {
        var each = Budget * 7 / 10;
        var message = new string('m', 2_000);
        var (result, root, text) = await RunAsync(Unavailable("use1", message), Replied("use2", each), Replied("use3", each), Unavailable("use4", message));

        Assert.True(Bytes(text) <= Budget);
        foreach (var store in new[] { "use1", "use4" })
        {
            var entry = EntryOf(root, store);
            Assert.False(IsCut(entry));
            Assert.Equal("unavailable", (string)entry["status"]!);
            Assert.Equal(message, (string)entry["message"]!);
        }

        Assert.False(IsCut(EntryOf(root, "use2")));
        Assert.True(IsCut(EntryOf(root, "use3")));
        Assert.DoesNotContain("use1", (string)root["budget_note"]!, StringComparison.Ordinal);
        Assert.DoesNotContain("use4", (string)root["budget_note"]!, StringComparison.Ordinal);
        Assert.False(result.IsError);
    }

    /// <summary>The front door's instructions say what a read that names no store answers (#9989), within the instructions budget, and a
    /// server that is not a front door does not carry the sentence.</summary>
    [Fact]
    public void TheFrontDoorInstructions_SayANoStoreReadAnswersOncePerStoreWithinOneBudget()
    {
        var directory = new FakeFrontDoorDirectory("use1", "use2");
        var router = new DarlingFrontDoorRouter(directory, new FakeFrontDoorPeers(), TimeSpan.FromSeconds(30));

        foreach (var writes in new[] { DarlingMcpWritePolicy.Effective.Off, new DarlingMcpWritePolicy.Effective(Writes: true, ServerAdmin: true) })
        {
            var frontDoor = InstructionsOf(router, writes);
            Assert.Contains("A read that names no store is asked of every store", frontDoor, StringComparison.Ordinal);
            Assert.Contains("budget_note", frontDoor, StringComparison.Ordinal);
            Assert.Contains($"{Budget:#,0}-byte", frontDoor, StringComparison.Ordinal);
            Assert.True(DarlingMcpInstructionsBudgetTests.SentLength(frontDoor) <= DarlingMcpInstructionsBudgetTests.InstructionsBudget,
                $"the front door instructions are {frontDoor.Length} characters; the budget is {DarlingMcpInstructionsBudgetTests.InstructionsBudget}");

            Assert.DoesNotContain("A read that names no store", InstructionsOf(null, writes), StringComparison.Ordinal);
        }
    }

    private static string InstructionsOf(DarlingFrontDoorRouter? router, DarlingMcpWritePolicy.Effective writes)
    {
        var services = new ServiceCollection();
        foreach (var serviceType in McpToolsListBudgetTests.ToolServiceParameterTypes())
        {
            services.AddSingleton(serviceType, _ => null!);
        }

        DarlingMcpHostService.ConfigureMcpServices(services, DarlingPeerDirectory.Snapshot.Empty, writes: writes, frontDoor: router);
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptions<McpServerOptions>>().Value.ServerInstructions ?? string.Empty;
    }
}
