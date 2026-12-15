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
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #9879: what an on-demand <c>analyze_server</c> reply says about the family reads its time budget stopped. Over a long
/// window on a busy server the query-history families (parameter sensitivity, plan advisory, bad actor, procedure stats)
/// each read every row of the window, and on a store that answers slowly any family's read can take as long. The pass
/// gives the family stage a stated time: on a SQL Server target every family reads under it. One that has not finished is
/// stopped, and the reply names it in <c>families_left_out</c>, in the style of <c>findings_left_out</c>: which family,
/// why, and where its findings can still be read.
///
/// <para>#9966: a PostgreSQL target has two families under the same budget, <c>queries</c> (every statement-history row
/// of the window) and <c>io</c> (every I/O counter row of the window), named the same way.</para>
/// </summary>
public static class FamilyTimeBudget
{
    /// <summary>The time an on-demand <c>analyze_server</c> pass gives its family reads, from the start of the pass.</summary>
    public static readonly TimeSpan OnDemand = TimeSpan.FromSeconds(3);

    /// <summary>The reason word every <c>families_left_out</c> entry carries.</summary>
    public const string Reason = "time_budget";

    /// <summary>
    /// The sentence for the reply's caveat, or null when no family was left out. It names what was left out. Where the
    /// stored findings are is <see cref="StageTimeBudget.NotStored"/>, which the reply adds once.
    /// </summary>
    public static string? Describe(IReadOnlyList<string> leftOut, TimeSpan? budget)
    {
        if (leftOut is null || leftOut.Count == 0)
            return null;

        var seconds = (budget ?? OnDemand).TotalSeconds.ToString("0.#", CultureInfo.InvariantCulture);
        var names = string.Join(", ", leftOut);
        return leftOut.Count == 1
            ? $"1 family was left out for time ({names}): this call gives its family reads {seconds} s from its start and that read had not finished, so no finding from it is in this answer and its absence is not an all-clear. A shorter hours_back finishes inside the budget, and the scheduled pass reads every family without one."
            : $"{leftOut.Count} families were left out for time ({names}): this call gives its family reads {seconds} s from its start and those reads had not finished, so no finding from them is in this answer and their absence is not an all-clear. A shorter hours_back finishes inside the budget, and the scheduled pass reads every family without one.";
    }

    /// <summary>
    /// <paramref name="payload"/> itself when no family was left out, so such a reply keeps its bytes. Otherwise the payload
    /// as a <see cref="JsonObject"/> with <c>families_left_out</c> appended last: one entry per family, in family order.
    /// </summary>
    public static object Attach(
        object payload, IReadOnlyList<string> leftOut, TimeSpan? budget, JsonSerializerOptions options, ReadTimeline? timeline = null)
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (leftOut is null || leftOut.Count == 0)
            return payload;

        var reply = payload as JsonObject ?? JsonSerializer.SerializeToNode(payload, options)!.AsObject();
        var seconds = Math.Round((budget ?? OnDemand).TotalSeconds, 1);
        reply["families_left_out"] = new JsonArray(leftOut.Select(family =>
        {
            var entry = new JsonObject
            {
                ["family"] = family,
                ["reason"] = Reason,
                ["budget_seconds"] = seconds,
                ["read_it_with"] = $"a shorter hours_back, or {StageTimeBudget.LastWholePass}"
            };

            /* #11356: whether the read had started when the budget ended: false is a family that never had a slot, true one
               the deadline stopped part way. Absent when the reply has no timeline to say. */
            if (timeline?.WasStarted(ReadTimeline.FamilyStage, family) is { } started)
                entry["started"] = started;
            return (JsonNode)entry;
        }).ToArray());
        return reply;
    }

    /// <summary>
    /// The sentences for a <c>compare_analysis</c> reply's caveat (#10096), or null when neither window left a family
    /// out. <see cref="Describe"/> names the families, and the rest says which window left each out and that the
    /// comparison holds none of them on either side.
    /// </summary>
    public static string? DescribeComparison(ComparisonFamilyCuts cuts)
    {
        ArgumentNullException.ThrowIfNull(cuts);
        if (!cuts.Any)
            return null;

        var windows = new List<string>(2);
        if (cuts.Baseline.Count > 0)
            windows.Add($"the baseline window left out {string.Join(", ", cuts.Baseline)}");
        if (cuts.Comparison.Count > 0)
            windows.Add($"the comparison window left out {string.Join(", ", cuts.Comparison)}");
        return $"{Describe(cuts.Families, cuts.Budget)} Both windows read under that one budget: {string.Join(" and ", windows)}. A family left out of either window is taken out of both, so no fact of it is compared and none counts as new, worse, better or resolved.";
    }

    /// <summary>#11813: the <c>empty_because</c> cause the time budget accounts for.</summary>
    private const string EmptyBecauseTimeBudget = Reason;

    /// <summary>#11813: the <c>empty_because</c> cause for families that finished reading and held no facts.</summary>
    private const string EmptyBecauseNoFacts = "no_facts_collected";

    /// <summary>
    /// #11813: why a comparison with no fact in either window (after the families the time budget left out are taken out of
    /// both) is empty. Empty when no family was left out: the comparison then holds no fact because none was collected, which
    /// the reply's own lead says. <see cref="EmptyBecauseTimeBudget"/> alone when every family was left out, so the
    /// comparison could not run. Both causes when some families were left out and the ones that finished held no facts.
    /// </summary>
    public static IReadOnlyList<string> EmptyCauses(ComparisonFamilyCuts cuts)
    {
        ArgumentNullException.ThrowIfNull(cuts);
        if (!cuts.Any)
            return [];
        return cuts.EveryFamilyLeftOut ? new[] { EmptyBecauseTimeBudget } : new[] { EmptyBecauseTimeBudget, EmptyBecauseNoFacts };
    }

    /// <summary>
    /// #11813: the lead of a <c>compare_analysis</c> reply whose two windows hold no fact once the families the time budget
    /// left out are taken out of both, or null when no family was left out (the reply then keeps its no-facts-collected lead).
    /// When every family was left out the lead says so, and says this is not a report that no facts were collected, so it does
    /// not send the reader to the collection log. When some families were left out and the ones that finished held no facts,
    /// it says both. <see cref="DescribeComparison"/> follows in both, naming the families and the window that left each out.
    /// </summary>
    public static string? DescribeEmptyComparison(string server, ComparisonFamilyCuts cuts)
    {
        ArgumentNullException.ThrowIfNull(cuts);
        if (!cuts.Any)
            return null;

        var detail = DescribeComparison(cuts);
        if (cuts.EveryFamilyLeftOut)
            return $"No family finished reading within the time budget in at least one window, so nothing could be compared for {server}: this is NOT a report that no facts were collected, and NOT a report that nothing changed. {detail}";

        return $"The time budget left out {string.Join(", ", cuts.Families)} in at least one window and the families that finished held no facts in either window, so there is nothing to compare for {server}: this is NOT a report that nothing changed. Both causes apply. {detail} For the families that finished, fact collection needs collected data in the window it scores: check that collection covered both periods (get_collection_log) before drawing any conclusion from this comparison.";
    }

    /// <summary>
    /// #11813: <paramref name="reply"/> itself when no family was left out, so such a reply keeps its bytes. Otherwise the reply as a
    /// <see cref="JsonObject"/> with <c>empty_because</c> appended last: the causes <see cref="EmptyCauses"/> names, so a caller
    /// reads which kind of nothing the comparison is from a field and not from the prose.
    /// </summary>
    public static object AttachEmptyBecause(object reply, ComparisonFamilyCuts cuts, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(reply);
        ArgumentNullException.ThrowIfNull(cuts);
        if (!cuts.Any)
            return reply;

        var node = reply as JsonObject ?? JsonSerializer.SerializeToNode(reply, options)!.AsObject();
        node["empty_because"] = new JsonArray(EmptyCauses(cuts).Select(cause => (JsonNode)JsonValue.Create(cause)!).ToArray());
        return node;
    }
}

/// <summary>
/// #10096: the families an on-demand comparison of two windows left out for time. <see cref="Families"/> names each
/// once, the baseline window's first. <see cref="Baseline"/> and <see cref="Comparison"/> are the ones each window's own
/// read left out, in family order. The comparison holds no fact of any of them on either side.
/// </summary>
public sealed record ComparisonFamilyCuts(
    IReadOnlyList<string> Families, IReadOnlyList<string> Baseline, IReadOnlyList<string> Comparison, TimeSpan? Budget)
{
    /// <summary>A comparison that left no family out, and one that ran with no budget.</summary>
    public static readonly ComparisonFamilyCuts None = new([], [], [], null);

    /// <summary>Whether either window left a family out.</summary>
    public bool Any => Families.Count > 0;

    /// <summary>
    /// #11813: how many families the budget governed in the comparison: each one either window read under it, finished or
    /// left out. 0 when the comparison did not count them.
    /// </summary>
    public int FamiliesUnderBudget { get; init; }

    /// <summary>
    /// #11813: whether the collector also ran families outside the budget (a PostgreSQL target runs only its queries and io
    /// families under it), so the families left out are not every family the windows read.
    /// </summary>
    public bool FamiliesRanOutsideBudget { get; init; }

    /// <summary>
    /// #11813: whether every family the windows read was left out for time, so no family finished in at least one window and
    /// the comparison could not run. False when no family was left out, when the count is unknown, and when the collector ran
    /// families outside the budget.
    /// </summary>
    public bool EveryFamilyLeftOut => Any && !FamiliesRanOutsideBudget && FamiliesUnderBudget > 0 && Families.Count >= FamiliesUnderBudget;

    /// <summary>
    /// #10454: the baseline metrics the comparison needed whose read had not finished when the budget ended, in ordinal
    /// order. Their keys are banded by the absolute rule, and <see cref="ComparisonBanding.BandRulesPayloadFor"/> names them.
    /// Empty when every read finished, and always empty for a comparison with no budget.
    /// </summary>
    public IReadOnlyList<string> BaselinesLeftOut { get; init; } = [];
}
