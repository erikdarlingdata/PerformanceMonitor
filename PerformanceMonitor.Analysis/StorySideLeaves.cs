/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The payload and prose of a story's side leaves (#3691): config-advisory facts off a path node by an active edge the greedy
/// walk did not follow. <c>InferenceEngine.SweepSideLeaves</c> finds them. Shared so both engines and both SKUs word them alike.
/// <para>The walk takes only the highest-severity edge per node, and a config-advisory key roots at any positive severity, so
/// without this a lever would show as its own card or be skipped.</para>
/// <para>Emitted only when there is one: tool serializers write nulls, so a null <c>side_leaves</c> would change the bytes of
/// every clean pass, which the SQL Server exit checks pin.</para>
/// </summary>
public static class StorySideLeaves
{
    /// <summary>The phrase the composed sentence opens with — one spelling, so a test can find the sentence and a
    /// reader recognises the shape across engines (the <see cref="FactIdentity.SentenceMarker"/> pattern).</summary>
    public const string SentenceMarker = "A configuration lever hangs off this story:";

    /// <summary>
    /// The <c>side_leaves</c> array: one <c>key</c> + <c>advice</c> card per lever. Null, not empty, when there is none. The
    /// advice is the static block with no <c>value</c>, since a finding does not carry the lever's fact. #4730: StoryText
    /// carries it too.
    /// </summary>
    public static object? ToPayload(IReadOnlyList<string>? sideLeafKeys)
    {
        if (sideLeafKeys is null || sideLeafKeys.Count == 0)
            return null;

        var cards = new List<object>(sideLeafKeys.Count);
        foreach (var key in sideLeafKeys)
        {
            var advice = FactAdvice.GetForFactKey(key);
            cards.Add(new
            {
                key,
                advice = advice is null ? null : new
                {
                    headline = advice.Headline,
                    investigation = advice.Investigation,
                    remediation = advice.Remediation
                }
            });
        }

        return cards;
    }

    /// <summary>
    /// Adds <c>side_leaves</c> to one finding's payload object only when a lever hangs off it. With none, the same
    /// <paramref name="payload"/> reference comes back, so a clean pass's bytes cannot move. With levers the payload is serialized
    /// to a <see cref="JsonObject"/> with the caller's options and the array is appended last, the
    /// <see cref="CollectionCaveats.Attach"/> shape, so two renderers cannot drift apart.
    /// </summary>
    public static object Attach(object payload, IReadOnlyList<string>? sideLeafKeys, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var block = ToPayload(sideLeafKeys);
        if (block is null) return payload;

        var node = JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the finding payload did not serialize to a JSON object");
        node["side_leaves"] = JsonSerializer.SerializeToNode(block, options);
        return node;
    }

    /// <summary>
    /// One sentence per lever, with a leading space to append to prose, carrying the lever's composed headline from
    /// <paramref name="factsByKey"/> (#4730). <c>get_analysis_findings</c>, the viewer and e-mail render StoryText alone, so
    /// the headline goes here and the fix in <see cref="RemediationSentence"/>. Null when there is no lever.
    /// </summary>
    public static string? Sentence(IReadOnlyList<string>? sideLeafKeys, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        if (sideLeafKeys is null || sideLeafKeys.Count == 0)
            return null;
        var sentences = new StringBuilder();
        foreach (var key in sideLeafKeys)
        {
            var headline = FactAdvice.Compose(key, factsByKey)?.Headline?.Trim();
            var body = string.IsNullOrEmpty(headline) ? $"`{key}`" : $"`{key}`: {headline}";
            sentences.Append(' ').Append(SentenceMarker).Append(' ').Append(body);
            if (!EndsWithTerminator(body))
                sentences.Append('.');
        }
        return sentences.ToString();
    }

    /// <summary>
    /// One clause per lever that composes to a remediation, introduced by its key so the reader knows whose fix it is (#4730),
    /// with a leading space. Null when none does, so the root's remediation keeps its bytes.
    /// </summary>
    public static string? RemediationSentence(IReadOnlyList<string>? sideLeafKeys, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        if (sideLeafKeys is null || sideLeafKeys.Count == 0)
            return null;
        StringBuilder? clauses = null;
        foreach (var key in sideLeafKeys)
        {
            var remediation = FactAdvice.Compose(key, factsByKey)?.Remediation?.Trim();
            if (string.IsNullOrEmpty(remediation))
                continue;
            clauses ??= new StringBuilder();
            clauses.Append(" For `").Append(key).Append("`: ").Append(remediation);
            if (!EndsWithTerminator(remediation))
                clauses.Append('.');
        }
        return clauses?.ToString();
    }

    private static bool EndsWithTerminator(string text) =>
        text.Length > 0 && (text[^1] == '.' || text[^1] == '!' || text[^1] == '?');
}
