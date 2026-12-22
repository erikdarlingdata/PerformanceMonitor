/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#8901: <c>get_change_watches</c> is held to its response budget, including when the newest watch fits only without the cut note.</summary>
public sealed class ChangeWatchBudgetTests
{
    private static JsonObject Watch(string id, int changes) => new()
    {
        ["watch_id"] = id,
        ["state"] = "closed",
        ["changes"] = new JsonArray(Enumerable.Range(0, changes).Select(i => (JsonNode)new JsonObject
        {
            ["change_time"] = $"2026-11-01T10:{i:D2}:00.0000000Z",
            ["kind"] = "plan_force",
            ["what"] = $"Query Store plan forced: query {1000 + i} in database SalesDb now uses plan {5000 + i}, forced by the plan forcing policy after a regression.",
        }).ToArray()),
    };

    private static JsonObject Payload(params JsonObject[] watches) => new()
    {
        ["server"] = "sql1",
        ["state"] = "all",
        ["watch_count"] = watches.Length,
        ["watches"] = new JsonArray(watches.Select(w => w.DeepClone()).ToArray()),
    };

    private static int Bytes(JsonNode node) => Encoding.UTF8.GetByteCount(node.ToJsonString());

    [Theory]
    [InlineData(2)]
    [InlineData(1)]
    public void TheNewestWatchThatFitsOnlyWithoutTheCutNote_IsStillCutByChanges_AndTheAnswerIsWithinTheBudget(int watchCount)
    {
        var newest = Watch("newest", 40);
        var payload = watchCount == 2 ? Payload(newest, Watch("older", 3)) : Payload(newest);

        /* The budget is the newest watch's bare size plus a little: it fits, but the shared cut's note does not. */
        var bare = Payload(newest);
        bare["watch_count"] = watchCount;
        var budget = Bytes(bare) + 20;

        var json = DarlingMcpChangeWatchTools.FitToBudget(payload, budget);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= budget, $"answer is {Encoding.UTF8.GetByteCount(json)} bytes, budget {budget}.");
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var watch = Assert.Single(root.GetProperty("watches").EnumerateArray());
        Assert.Equal("newest", watch.GetProperty("watch_id").GetString());
        Assert.True(watch.GetProperty("changes_left_out").GetInt32() > 0);
        Assert.Equal(40 - watch.GetProperty("changes_left_out").GetInt32(), watch.GetProperty("changes").GetArrayLength());
    }

    /// <summary>#12519: a watch of two changes cut to one reads "1 of its 2 changes was left out and the newest 1 change is kept", each verb agreeing with its count.</summary>
    [Fact]
    public void AWatchOfTwoChangesCutToOne_SaysOneWasLeftOutAndOneIsKept()
    {
        var newest = Watch("newest", 2);
        foreach (var change in newest["changes"]!.AsArray())
        {
            change!["what"] = new string('x', 1000);
        }

        var payload = Payload(newest);
        var budget = Bytes(payload) - 100;

        var json = DarlingMcpChangeWatchTools.FitToBudget(payload, budget);

        var root = JsonDocument.Parse(json).RootElement;
        var watch = Assert.Single(root.GetProperty("watches").EnumerateArray());
        Assert.Equal(1, watch.GetProperty("changes_left_out").GetInt32());
        Assert.Equal(1, watch.GetProperty("changes").GetArrayLength());
        var note = root.GetProperty("budget_note").GetString()!;
        var m = Regex.Match(note, @"(?<out>[\d,]+) of its (?<total>[\d,]+) changes (?<outVerb>was|were) left out and the newest (?<kept>[\d,]+) changes? (?<keptVerb>is|are) kept");
        Assert.True(m.Success, note);
        var leftOut = int.Parse(m.Groups["out"].Value, NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
        var kept = int.Parse(m.Groups["kept"].Value, NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
        Assert.Equal(1, leftOut);
        Assert.Equal(leftOut == 1 ? "was" : "were", m.Groups["outVerb"].Value);
        Assert.Equal(kept == 1 ? "is" : "are", m.Groups["keptVerb"].Value);
    }

    /// <summary>#12519: the applied-changes page note names how many were left out, and its verb agrees with that count.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void AnAppliedPageThatLeavesOutSome_SaysSoWithAVerbThatAgreesWithTheCount(int leftOutCount)
    {
        var applied = new DateTime(2026, 11, 1, 10, 0, 0, DateTimeKind.Utc);
        var row = new PerfCastAppliedChange(
            1, 7, "index", "none", null, applied, applied.AddHours(1), "mcp:test", null, AppliedChangeRules.StateRecorded, null, null, null, null, null);
        var read = new DarlingMcpAppliedChangesSection.Read([row], 1 + leftOutCount, []);

        var section = DarlingMcpAppliedChangesSection.Build(read, 0);

        Assert.Equal(leftOutCount, section["applied_changes_left_out"]!.GetValue<int>());
        var note = section["applied_budget_note"]!.GetValue<string>();
        var m = Regex.Match(note, @"so (?<out>[\d,]+) (?<verb>was|were) left out");
        Assert.True(m.Success, note);
        var leftOut = int.Parse(m.Groups["out"].Value, NumberStyles.AllowThousands, CultureInfo.InvariantCulture);
        Assert.Equal(leftOutCount, leftOut);
        Assert.Equal(leftOut == 1 ? "was" : "were", m.Groups["verb"].Value);
    }

    [Fact]
    public void AnAnswerThatFitsTheBudget_IsLeftWhole()
    {
        var payload = Payload(Watch("newest", 5), Watch("older", 3));
        var json = DarlingMcpChangeWatchTools.FitToBudget(payload, 1_000_000);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.False(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(2, root.GetProperty("watches").GetArrayLength());
    }
}
