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
/// The payload and prose shape of a story's side leaves: the config-advisory facts hanging off a node on the story's path by an
/// active edge the greedy walk did not follow (#3691). <c>InferenceEngine.SweepSideLeaves</c> finds them, and this class holds
/// the two places they reach a reader, in the shared assembly so both engines' <c>analyze_server</c> renderers and both SKUs'
/// advice composition use the same words.
/// <para>The traversal takes the single highest-severity active edge per node, so a lever such as
/// <c>CONFIG_PG_MAINT_WORK_MEM</c> (the memory bound on how much of the vacuum backlog one autovacuum pass can clear) is
/// skipped, and a config-advisory key roots at any positive severity, so it would root its own one-node card beside the
/// incident it belongs to.</para>
/// <para><b>Emitted only when there is something to emit.</b> The tools' serializer options write nulls, so a null
/// <c>side_leaves</c> property would change the bytes of every finding of every clean pass, which the SQL Server exit checks
/// pin. <see cref="Attach"/> follows <see cref="CollectionCaveats.Attach"/>: with no lever it returns the caller's payload
/// untouched, with levers it appends the array as the last property of a <see cref="JsonObject"/>. <see cref="Sentence"/>
/// returns null with no lever, so a story this does not concern keeps its advice byte for byte.</para>
/// </summary>
public static class StorySideLeaves
{
    /// <summary>The phrase the composed sentence opens with — one spelling, so a test can find the sentence and a
    /// reader recognises the shape across engines (the <see cref="FactIdentity.SentenceMarker"/> pattern).</summary>
    public const string SentenceMarker = "A configuration lever hangs off this story:";

    /// <summary>
    /// The <c>side_leaves</c> array: one card per lever, with the same <c>key</c> + <c>advice</c> shape the finding's own card
    /// carries. Null (not empty) when there is no lever, so a caller writes the property only when owed (see the class summary on
    /// byte identity).
    /// <para>The advice is the static block and there is no <c>value</c>: a finding does not carry the lever's fact (the scored
    /// fact set lives in the analysis pass, which is why <see cref="AnalysisFinding.RootFactValue"/> is a copied scalar). The card
    /// states the shared advice for its key (<see cref="FactAdvice.GetForFactKey"/>, which routes <c>CONFIG_PG_*</c> to
    /// <c>PgTargetAdvice</c>), and the value-stated reading stays in <c>get_analysis_facts</c>. The root's frozen StoryText carries
    /// it too, composed by <see cref="Sentence"/> and <see cref="RemediationSentence"/> (#4730).</para>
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
    /// The sentences a story's investigation gains when a lever hangs off it, one per lever: "A configuration lever hangs off this
    /// story: `CONFIG_PG_MAINT_WORK_MEM` - maintenance_work_mem is being tested by ..." with a leading space so they append to the
    /// existing prose. The text after the dash is the lever's own composed headline, read from the full fact set in
    /// <paramref name="factsByKey"/> (#4730). A lever that composes to no advice gets its key named and nothing after it.
    /// <para>The advice travels here and not on a card because the walk consumed the lever, and only <c>analyze_server</c> renders
    /// the <c>side_leaves</c> array (<see cref="ToPayload"/>). <c>get_analysis_findings</c>, the viewer and the e-mail render the
    /// frozen StoryText alone, so the headline is here and the remediation is in <see cref="RemediationSentence"/>. Returns null
    /// when there is no lever.</para>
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
    /// The clauses a story's remediation gains when a lever hangs off it, one per lever that composes to a remediation:
    /// " For `CONFIG_PG_MAINT_WORK_MEM`: Raise autovacuum_work_mem (reload, not restart) ..." with a leading space so they append to
    /// the root's remediation. The text after the colon is the lever's own composed remediation, introduced by its key so the reader
    /// can tell whose fix it is (#4730). Returns null when no lever composes to a remediation, so the root's remediation keeps its
    /// bytes.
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
