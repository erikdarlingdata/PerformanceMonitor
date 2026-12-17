/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11949 (follow-up of #11920): <c>ComposePanelRunner.ApplyResponseBudget</c> cut only <c>rows</c>, though the <c>annotations</c> overlays count
/// toward the byte budget too. These facts drive it over built payloads, so the kept rows and events can be read by name: a time series keeps
/// its newest rows (and an inverted <c>keepNewest</c> would fail them), a ranked panel its first rows, and overlays are cut to the newest events
/// per source and named in <c>budget_note</c>.
/// </summary>
public sealed class ComposePanelResponseBudgetTests
{
    private const int Budget = McpResponseBudget.DefaultBytes;

    private static JsonArray Rows(int count) =>
        new(Enumerable.Range(0, count).Select(i => (JsonNode)new JsonObject { ["label"] = $"row-{i:D4}", ["value"] = i * 1000L, ["pad"] = new string('p', 40) }).ToArray());

    private static JsonArray Overlays(int sources, int events) =>
        new(Enumerable.Range(0, sources).Select(s => (JsonNode)new JsonObject
        {
            ["source"] = $"source_{s}",
            ["events"] = new JsonArray(Enumerable.Range(0, events)
                .Select(i => (JsonNode)new JsonObject { ["ts"] = $"2026-12-16T10:{i / 60:D2}:{i % 60:D2}", ["label"] = $"s{s}-event-{i:D3}-some-database" }).ToArray()),
        }).ToArray());

    private static JsonObject Payload(JsonArray rows, JsonArray? annotations = null) =>
        new() { ["sql"] = "SELECT 1", ["rows"] = rows, ["annotations"] = annotations ?? new JsonArray() };

    private static int Bytes(JsonObject payload) => Encoding.UTF8.GetByteCount(payload.ToJsonString(McpHelpers.JsonOptions));

    private static string[] Labels(JsonObject payload, string key = "rows") =>
        ((JsonArray)payload[key]!).Select(r => (string)r!["label"]!).ToArray();

    [Theory]
    [InlineData(PanelMode.TimeSeries)]
    [InlineData(PanelMode.Ranked)]
    public void AReplyThatFits_IsLeftByteForByte(PanelMode mode)
    {
        var payload = Payload(Rows(20), Overlays(2, 20));
        var before = payload.ToJsonString(McpHelpers.JsonOptions);
        Assert.True(Bytes(payload) <= Budget);

        ComposePanelRunner.ApplyResponseBudget(payload, mode, Budget);

        Assert.Equal(before, payload.ToJsonString(McpHelpers.JsonOptions));
        Assert.False(payload.ContainsKey("budget_truncated"));
        Assert.False(payload.ContainsKey("budget_note"));
    }

    [Fact]
    public void ATimeSeriesOverTheBudget_KeepsItsNewestRows_OldestFirst()
    {
        var payload = Payload(Rows(600));

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        var kept = Labels(payload);
        Assert.InRange(kept.Length, 1, 599);
        Assert.Equal("row-0599", kept[^1]);
        Assert.Equal(Enumerable.Range(600 - kept.Length, kept.Length).Select(i => $"row-{i:D4}"), kept);
        Assert.True(Bytes(payload) <= Budget);
        Assert.True((bool)payload["budget_truncated"]!);
        Assert.Contains("timeBucket", (string)payload["budget_note"]!, StringComparison.Ordinal);
    }

    [Fact]
    public void ARankedPanelOverTheBudget_KeepsItsFirstRows()
    {
        var payload = Payload(Rows(600));

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.Ranked, Budget);

        var kept = Labels(payload);
        Assert.InRange(kept.Length, 1, 599);
        Assert.Equal(Enumerable.Range(0, kept.Length).Select(i => $"row-{i:D4}"), kept);
        Assert.True(Bytes(payload) <= Budget);
        Assert.True((bool)payload["budget_truncated"]!);
        var note = (string)payload["budget_note"]!;
        Assert.Contains("ranked order", note, StringComparison.Ordinal);
        Assert.DoesNotContain("timeBucket", note, StringComparison.Ordinal);
    }

    [Fact]
    public void OverlaysThatFillTheBudget_AreCutToTheNewestEventsPerSource_AndTheNoteSaysSo()
    {
        var payload = Payload(Rows(9), Overlays(4, 200));
        Assert.True(Bytes(payload) > Budget);

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        Assert.True(Bytes(payload) <= Budget, $"the reply was {Bytes(payload):N0} bytes.");
        Assert.Equal(9, ((JsonArray)payload["rows"]!).Count);
        var sources = (JsonArray)payload["annotations"]!;
        Assert.Equal(4, sources.Count);
        var counts = sources.Select(s => ((JsonArray)s!["events"]!).Count).ToArray();
        Assert.Single(counts.Distinct());
        Assert.InRange(counts[0], 1, 199);
        for (var s = 0; s < 4; s++)
        {
            var events = ((JsonArray)sources[s]!["events"]!).Select(e => (string)e!["label"]!).ToArray();
            Assert.Equal($"source_{s}", (string)sources[s]!["source"]!);
            Assert.Equal(Enumerable.Range(200 - counts[0], counts[0]).Select(i => $"s{s}-event-{i:D3}-some-database"), events);
        }

        Assert.True((bool)payload["budget_truncated"]!);
        var note = (string)payload["budget_note"]!;
        Assert.Contains("annotation overlays were cut to the newest", note, StringComparison.Ordinal);
        Assert.Contains("fewer annotation sources", note, StringComparison.Ordinal);
        Assert.DoesNotContain("rows were read", note, StringComparison.Ordinal);
    }

    [Fact]
    public void ASparseSourceKeepsAllItsEvents_WhileANoisyOneIsCut()
    {
        var overlays = Overlays(4, 200);
        var sparse = (JsonArray)overlays[3]!["events"]!;
        while (sparse.Count > 3)
        {
            sparse.RemoveAt(0);
        }

        var payload = Payload(Rows(5), overlays);
        Assert.True(Bytes(payload) > Budget);
        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        var sources = (JsonArray)payload["annotations"]!;
        Assert.Equal(3, ((JsonArray)sources[3]!["events"]!).Count);
        Assert.InRange(((JsonArray)sources[0]!["events"]!).Count, 4, 199);
        Assert.True(Bytes(payload) <= Budget);
    }

    [Fact]
    public void RowsAndOverlaysBothOverTheBudget_AreBothCut_AndTheNoteNamesBoth()
    {
        var payload = Payload(Rows(600), Overlays(4, 200));

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        Assert.True(Bytes(payload) <= Budget, $"the reply was {Bytes(payload):N0} bytes.");
        Assert.Equal("row-0599", Labels(payload)[^1]);
        Assert.InRange(Labels(payload).Length, 1, 599);
        var note = (string)payload["budget_note"]!;
        Assert.Contains("rows were read", note, StringComparison.Ordinal);
        Assert.Contains("annotation overlays were cut to the newest", note, StringComparison.Ordinal);
    }

    [Fact]
    public void OneRowOverTheBudget_AfterTheOverlaysWereCut_KeepsBudgetTruncatedAndTheOverlaySentence()
    {
        /* #11964: one 20 KB row cannot be cut (nothing to bisect), so CapArray used to write budget_truncated false over the overlay sentence. */
        var row = new JsonObject { ["label"] = "row-0000", ["pad"] = new string('p', 20_000) };
        var payload = Payload(new JsonArray(row), Overlays(4, 200));
        Assert.True(Bytes(payload) > Budget);

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        Assert.Single((JsonArray)payload["rows"]!);
        Assert.True((bool)payload["budget_truncated"]!);
        Assert.Contains("annotation overlays were cut to the newest", (string)payload["budget_note"]!, StringComparison.Ordinal);
    }

    [Fact]
    public void RowsOverTheBudget_WithSmallOverlays_LeavesTheOverlaysWhole()
    {
        var overlays = Overlays(2, 10);
        var payload = Payload(Rows(600), overlays);
        var whole = overlays.ToJsonString(McpHelpers.JsonOptions);

        ComposePanelRunner.ApplyResponseBudget(payload, PanelMode.TimeSeries, Budget);

        Assert.Equal(whole, ((JsonArray)payload["annotations"]!).ToJsonString(McpHelpers.JsonOptions));
        var note = (string)payload["budget_note"]!;
        Assert.Contains("rows were read", note, StringComparison.Ordinal);
        Assert.DoesNotContain("annotation overlays", note, StringComparison.Ordinal);
    }
}
