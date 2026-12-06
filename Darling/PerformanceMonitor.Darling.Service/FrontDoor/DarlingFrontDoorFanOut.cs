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
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.FrontDoor;

/// <summary>
/// The front door's answer to a read that names no server and no store (#6840): the read is asked of every store that is not held,
/// in parallel, and the answers are put in one text block with each store's own answer kept apart. Nothing is merged, so each
/// store's <c>status</c> words (<c>empty</c>, <c>not_collected</c>, <c>busy</c>) stay what that store said.
/// </summary>
internal static class DarlingFrontDoorFanOut
{
    /// <summary>The front door's instructions sentence for a read that names no store: it is asked of every store, the answer holds one reply per store
    /// within one response budget, and the answer names any store it left out and the call that reads it.</summary>
    internal static readonly string InstructionsLine = string.Create(CultureInfo.InvariantCulture,
        $"A read that names no store is asked of every store and answers once per store within one {McpResponseBudget.DefaultBytes:#,0}-byte reply: a store whose reply does not fit is a short entry (budget_cut) and budget_note names it and the call that reads it.");

    /// <summary>
    /// Asks <paramref name="askStore"/> for each store whose health is not <see cref="FrontDoorStoreHealth.AuthFailed"/> (a held store is
    /// not called, so a wrong token is not sent again) and builds the answer:
    /// <c>{"front_door":true,"tool":...,"stores":[{"store":...,"is_error":false,"result":...},{"store":...,"status":"unavailable","message":...}]}</c>.
    /// The envelope is held to <see cref="McpResponseBudget.DefaultBytes"/> (<see cref="FitToBudget"/>): a store whose reply does not fit is a short
    /// <c>{"store":...,"budget_cut":true,"reply_bytes":...,"message":...}</c> entry and the envelope says so (<c>budget_truncated</c>, <c>budget_note</c>).
    /// <c>IsError</c> is set only when every store failed, a failure being an unavailable store or a result the store marked as an error. A store left out for size did not fail.
    /// </summary>
    internal static async Task<CallToolResult> RunAsync(
        string tool,
        IReadOnlyList<FrontDoorStoreState> stores,
        Func<string, Task<DarlingFrontDoorRouter.StoreOutcome>> askStore,
        CancellationToken ct)
    {
        /* No store to ask is not "asked every store, nothing to report": answer what the one-store path answers when it has no store. */
        if (stores.Count == 0)
        {
            return new CallToolResult
            {
                Content = new List<ContentBlock>
                {
                    new TextContentBlock { Text = McpHelpers.Status("unavailable", "No store is reachable right now, so the front door cannot answer.") },
                },
                IsError = true,
            };
        }

        var tasks = stores
            .Select(state => state.Health == FrontDoorStoreHealth.AuthFailed
                ? Task.FromResult(new DarlingFrontDoorRouter.StoreOutcome(
                    state.Store.Name, null, $"Store '{state.Store.Name}' refused the front door's token, so it is not asked until the hold ends."))
                : askStore(state.Store.Name))
            .ToList();

        var outcomes = await Task.WhenAll(tasks).WaitAsync(ct).ConfigureAwait(false);

        var slots = new List<Slot>(outcomes.Length);
        var allFailed = outcomes.Length > 0;
        foreach (var outcome in outcomes)
        {
            if (outcome.Result is null)
            {
                slots.Add(new Slot(
                    outcome.Store,
                    new JsonObject
                    {
                        ["store"] = outcome.Store,
                        ["status"] = "unavailable",
                        ["message"] = outcome.Message,
                    },
                    null));
                continue;
            }

            var isError = outcome.Result.IsError == true;
            allFailed &= isError;
            slots.Add(new Slot(
                outcome.Store,
                new JsonObject
                {
                    ["store"] = outcome.Store,
                    ["is_error"] = isError,
                    ["result"] = ResultNode(outcome.Result),
                },
                Encoding.UTF8.GetByteCount(TextOf(outcome.Result))));
        }

        return new CallToolResult
        {
            Content = new List<ContentBlock> { new TextContentBlock { Text = FitToBudget(tool, slots) } },
            IsError = allFailed,
        };
    }

    /// <summary>One store's entry as the caller sees it when its reply is kept, and the size of that reply (null for an unavailable store, whose entry is short already).</summary>
    private sealed record Slot(string Store, JsonObject Entry, int? ReplyBytes);

    /// <summary>
    /// The envelope text, held to <see cref="McpResponseBudget.DefaultBytes"/> the way each store holds its own reply: measured as the text the
    /// caller gets. Entries stay in store order. The first store with a reply is always kept whole (it is what that store would have answered
    /// alone, so the answer is never empty), and each later reply is kept only when the envelope still fits with it, the replies not kept
    /// written as short entries and the note counted. A later, smaller reply can fit after a larger one was cut. An unavailable store's entry
    /// is never cut. The cut sets <c>budget_truncated</c> and <c>budget_note</c> and nothing else: it is not a failure.
    /// </summary>
    private static string FitToBudget(string tool, IReadOnlyList<Slot> slots)
    {
        var cut = new bool[slots.Count];
        var text = Envelope(tool, slots, cut);
        if (Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes)
        {
            return text;
        }

        for (var i = 0; i < slots.Count; i++)
        {
            cut[i] = slots[i].ReplyBytes is not null;
        }

        var anchored = false;
        for (var i = 0; i < slots.Count; i++)
        {
            if (!cut[i])
            {
                continue;
            }

            cut[i] = false;
            if (!anchored)
            {
                anchored = true;
                continue;
            }

            if (Encoding.UTF8.GetByteCount(Envelope(tool, slots, cut)) > McpResponseBudget.DefaultBytes)
            {
                cut[i] = true;
            }
        }

        return Envelope(tool, slots, cut);
    }

    /// <summary>The envelope with the stores flagged in <paramref name="cut"/> as short entries. When any is cut, <c>budget_truncated</c> and <c>budget_note</c> come before <c>stores</c>, so they are read first.</summary>
    private static string Envelope(string tool, IReadOnlyList<Slot> slots, bool[] cut)
    {
        var entries = new JsonArray();
        var left = new List<Slot>();
        for (var i = 0; i < slots.Count; i++)
        {
            if (cut[i])
            {
                left.Add(slots[i]);
                entries.Add(new JsonObject
                {
                    ["store"] = slots[i].Store,
                    ["budget_cut"] = true,
                    ["reply_bytes"] = slots[i].ReplyBytes,
                    ["message"] = string.Create(CultureInfo.InvariantCulture,
                        $"This store's reply is {slots[i].ReplyBytes:#,0} bytes and did not fit beside the other stores' replies in the {McpResponseBudget.DefaultBytes:#,0}-byte response budget. Read it with the same call, {tool}, and store set to '{slots[i].Store}'."),
                });
            }
            else
            {
                entries.Add(slots[i].Entry.DeepClone());
            }
        }

        var root = new JsonObject
        {
            ["front_door"] = true,
            ["tool"] = tool,
        };
        if (left.Count > 0)
        {
            root["budget_truncated"] = true;
            root["budget_note"] = BudgetNote(tool, slots, left);
        }

        root["stores"] = entries;
        return root.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>The note a budget cut prints: how many store replies were read and kept (the shared cut sentence), the stores left out with their reply sizes, and the call that reads each. A first reply that is over the budget on its own says so.</summary>
    private static string BudgetNote(string tool, IReadOnlyList<Slot> slots, List<Slot> left)
    {
        var replied = slots.Count(s => s.ReplyBytes is not null);
        var leftOut = string.Join(", ", left.Select(s => string.Create(CultureInfo.InvariantCulture, $"{s.Store} ({s.ReplyBytes:#,0} bytes)")));
        var remedy = $"Left out: {leftOut}. Read a left-out store's reply with the same {tool} call and store set to that store.";
        var note = McpResponseBudget.PageCutNote(replied, replied - left.Count, "store order", "store replies", remedy);

        var first = slots.First(s => s.ReplyBytes is not null);
        return first.ReplyBytes > McpResponseBudget.DefaultBytes
            ? note + " The first reply is over the budget on its own, so it is kept whole."
            : note;
    }

    /// <summary>A store's result as a JSON value: its text parsed when it is JSON (every Darling tool answers JSON), else the text itself.</summary>
    internal static JsonNode? ResultNode(CallToolResult result)
    {
        var text = TextOf(result);
        try
        {
            return JsonNode.Parse(text);
        }
        catch (JsonException)
        {
            return JsonValue.Create(text);
        }
    }

    /// <summary>The text of every text block of a result, joined with a line feed.</summary>
    internal static string TextOf(CallToolResult result)
    {
        var builder = new StringBuilder();
        foreach (var block in result.Content.OfType<TextContentBlock>())
        {
            if (builder.Length > 0)
            {
                builder.Append('\n');
            }

            builder.Append(block.Text);
        }

        return builder.ToString();
    }
}
