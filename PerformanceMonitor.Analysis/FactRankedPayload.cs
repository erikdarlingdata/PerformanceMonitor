/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// How a fact's <see cref="Fact.Ranked"/> list reaches an MCP caller (#3691), the payload half of <see cref="RankedObject"/>.
/// Separate from <c>AnalysisModels.cs</c> because it knows <see cref="JsonObject"/> and the tools' serializer options.
/// <para><see cref="ToPayload"/> returns null below two entries (<see cref="Fact.ObjectName"/> and <see cref="Fact.Value"/> say
/// it all), and <see cref="Attach"/> then leaves the payload untouched. Attach rather than a property: <c>McpHelpers.JsonOptions</c>
/// keeps nulls, so an anonymous-object <c>ranked = ToPayload(...)</c> would write <c>"ranked": null</c> on every card, and the SQL
/// Server exit checks pin those bytes. Same pattern as <see cref="StorySideLeaves.Attach"/> and <c>CollectionCaveats.Attach</c>.</para>
/// </summary>
public static partial class FactRanked
{
    /// <summary>
    /// The <c>ranked</c> array <c>[{ object_name, database_name, value, figures }]</c>, worst first in the collector's rank order, or
    /// null when fewer than two objects are ranked.
    /// <para>Entry [0] is the subject, repeating the payload's <c>ObjectName</c> and <c>value</c> so a client need not prepend it (the
    /// <see cref="RankedObject"/> invariant keeps them in step). <see cref="RankedObject.Figures"/> passes through unrounded, matching
    /// the numbers in the card's prose.</para>
    /// </summary>
    public static object? ToPayload(IReadOnlyList<RankedObject>? ranked)
    {
        if (ranked is null || ranked.Count < 2)
            return null;

        var entries = new List<object>(ranked.Count);
        foreach (var o in ranked)
        {
            entries.Add(new
            {
                object_name = o.ObjectName,
                database_name = o.DatabaseName,
                value = o.Value,
                figures = o.Figures,
            });
        }

        return entries;
    }

    /// <summary>The facts whose subject is a query and whose one-query case must still be named (#6640): a card of one spilling
    /// query has no <c>ranked</c> array (it rides at two or more), and <c>get_analysis_facts</c> carries no <c>object_name</c>
    /// for any fact. These two keys get it, so every other fact's payload keeps its bytes.</summary>
    private static bool NamesItsSubjectInPayload(string key) =>
        key is "QUERY_SPILLS" or "PARAMETER_SENSITIVITY";

    /// <summary>
    /// #6640: adds <c>object_name</c> to a <c>get_analysis_facts</c> entry for the facts <see cref="NamesItsSubjectInPayload"/>
    /// lists, when the fact has one, and <c>query_id</c> (as text, so a JSON reader cannot round it) to a fact with a
    /// <see cref="Fact.QueryId"/>. Any other fact gets its own payload reference back.
    /// </summary>
    public static object AttachSubject(object payload, Fact fact, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentNullException.ThrowIfNull(fact);
        var named = NamesItsSubjectInPayload(fact.Key) && !string.IsNullOrEmpty(fact.ObjectName);
        if (!named && fact.QueryId is null)
            return payload;

        var node = JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the fact payload did not serialize to a JSON object");
        if (named)
            node["object_name"] = fact.ObjectName;
        if (fact.QueryId is { } queryId)
            node["query_id"] = queryId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return node;
    }

    /// <summary>
    /// Adds <c>ranked</c> to one card's payload only when the fact ranks two or more objects. With fewer, the same
    /// <paramref name="payload"/> reference comes back. With more, the payload is serialized to a
    /// <see cref="JsonObject"/> with the caller's options and the array is appended as the last property.
    /// </summary>
    public static object Attach(object payload, IReadOnlyList<RankedObject>? ranked, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var block = ToPayload(ranked);
        if (block is null) return payload;

        var node = JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the ranked payload's card did not serialize to a JSON object");
        node["ranked"] = JsonSerializer.SerializeToNode(block, options);
        return node;
    }
}
