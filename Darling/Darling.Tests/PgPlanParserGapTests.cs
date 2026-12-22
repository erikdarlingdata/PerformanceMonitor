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
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#12641: plan values the parser must mask, and deep plans it must read or count.</summary>
public sealed class PgPlanParserGapTests
{
    [Theory]
    [InlineData("Remote SQL", "SELECT id FROM public.t1 WHERE ((account_id = 4111))")]
    [InlineData("Vectorized Filter", "(device_id > 4111)")]
    public void ANumberInARemoteQueryOrVectorizedFilter_IsMasked_AndDoesNotSplitTheHash(string key, string text)
    {
        var first = Parse(Node(key, "\"" + text + "\""));
        var second = Parse(Node(key, "\"" + text.Replace("4111", "5222", StringComparison.Ordinal) + "\""));

        Assert.DoesNotContain("4111", first.PlanJson, StringComparison.Ordinal);
        Assert.Contains("t1", Parse(Node("Relation Name", "\"t1\"")).PlanJson, StringComparison.Ordinal);
        Assert.Equal(first.PlanHash, second.PlanHash);
    }

    [Fact]
    public void GroupingSetKeys_NestedArrays_AreRedacted()
    {
        var parsed = Parse(Node(
            "Grouping Sets",
            "[{\"Group Keys\": [[\"(CASE WHEN (name = 'Smith'::text) THEN 4111 ELSE 0 END)\"], []]}]"));

        Assert.DoesNotContain("Smith", parsed.PlanJson, StringComparison.Ordinal);
        Assert.DoesNotContain("4111", parsed.PlanJson, StringComparison.Ordinal);
    }

    [Fact]
    public void APlanFortyLevelsDeep_IsRead()
    {
        var parsed = PgPlanLogParser.FromBlock(1, 2, Deep(40), out var unreadable);

        Assert.False(unreadable);
        Assert.Equal(40, parsed!.Value.NodeCount);
    }

    [Fact]
    public void AWholePlanPastTheDepthLimit_IsCounted_AndACutOneIsNot()
    {
        Assert.Null(PgPlanLogParser.FromBlock(1, 2, Deep(PgPlanLogParser.MaxJsonDepth), out var tooDeep));
        Assert.True(tooDeep);

        var whole = Deep(3);
        Assert.Null(PgPlanLogParser.FromBlock(1, 2, whole[..(whole.Length / 2)], out var cut));
        Assert.False(cut);

        var log = "2026-12-21 10:00:00.000 UTC [1] 5 LOG:  duration: 1.000 ms  plan:\n\t"
            + Deep(PgPlanLogParser.MaxJsonDepth).Replace("\n", "\n\t", StringComparison.Ordinal) + "\n";
        Assert.Empty(PgPlanLogParser.Extract(log, out var counted));
        Assert.Equal(1, counted);
    }

    private static PgPlanLogParser.ParsedPlan Parse(string json) => PgPlanLogParser.FromBlock(1, 2, json)!.Value;

    private static string Node(string key, string value) =>
        "{\n  \"Plan\": {\n    \"Node Type\": \"Foreign Scan\",\n    \"" + key + "\": " + value + "\n  }\n}";

    /* Laid out as explain writes it: only the outer closing brace stands alone at a line's start. */
    private static string Deep(int levels)
    {
        var text = new StringBuilder("{\n  \"Plan\": ");
        foreach (var _ in Enumerable.Range(1, levels - 1))
        {
            text.Append("{ \"Node Type\": \"Nested Loop\", \"Plans\": [ ");
        }

        text.Append("{ \"Node Type\": \"Seq Scan\" }");
        foreach (var _ in Enumerable.Range(1, levels - 1))
        {
            text.Append(" ] }");
        }

        return text.Append("\n}").ToString();
    }
}
