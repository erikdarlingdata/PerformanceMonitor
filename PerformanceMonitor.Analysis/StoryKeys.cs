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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The fact keys one finding is about, typed (#3859): the chain the traversal walked (<see cref="AnalysisFinding.PathKeys"/>) and
/// the config levers hanging off it (<see cref="AnalysisFinding.SideLeafKeys"/>), in one object with one rule for reading them
/// together (<see cref="All"/>).
/// <para><b>Why a type.</b> A consumer that recovers the chain by splitting the rendered path
/// (<c>finding.StoryPath.Split(" → ")</c>) corrupts silently if a fact key ever contains the arrow or the join string changes.
/// The typed list (<see cref="AnalysisStory.Path"/>) is never parsed, so it cannot be mis-parsed.</para>
/// <para><b>Ephemeral, like <see cref="AnalysisFinding.SideLeafKeys"/>.</b> Neither list has an <c>analysis_findings</c> column.
/// Both are populated on the write path (the two finding stores copy them off the story) and are empty on a finding read back,
/// which is safe because both consumers are write-path-only: the drill-down collectors enrich the findings the pass just
/// produced, and <c>next_tools</c> is rendered by <c>analyze_server</c> from the pass's own findings. The rendered
/// <see cref="AnalysisFinding.StoryPath"/> string is the persisted, read-back spelling of the chain.</para>
/// </summary>
public sealed class StoryKeys
{
    /// <summary>No keys — the shape a caller with neither list passes, so no consumer needs a null check.</summary>
    public static readonly StoryKeys None = new([], []);

    /// <summary>
    /// The fact keys on the chain, root first, in traversal order: <see cref="AnalysisStory.Path"/> as recorded, carried through
    /// <see cref="AnalysisFinding.PathKeys"/>. The THREADPOOL attribution relabel is already applied, so these are the keys the
    /// rendered <see cref="AnalysisFinding.StoryPath"/> names.
    /// </summary>
    public IReadOnlyList<string> PathKeys { get; }

    /// <summary>
    /// The config levers hanging off the chain by an active edge the greedy walk did not follow (#3691),
    /// <see cref="AnalysisFinding.SideLeafKeys"/>. Beside the path, never in it: they take no part in the story's identity.
    /// </summary>
    public IReadOnlyList<string> SideLeafKeys { get; }

    private StoryKeys(IReadOnlyList<string> pathKeys, IReadOnlyList<string> sideLeafKeys)
    {
        PathKeys = pathKeys;
        SideLeafKeys = sideLeafKeys;
    }

    /// <summary>
    /// One finding's keys, as the write path left them. A finding read back from the store carries neither list and yields
    /// <see cref="None"/>'s empty lists, not null.
    /// </summary>
    public static StoryKeys ForFinding(AnalysisFinding finding)
    {
        ArgumentNullException.ThrowIfNull(finding);
        return new StoryKeys(finding.PathKeys, finding.SideLeafKeys);
    }

    /// <summary>
    /// A chain with no levers, named directly, for a caller that has the typed keys and no finding. Never a rendered path.
    /// </summary>
    public static StoryKeys OfPath(params string[] pathKeys) =>
        new(pathKeys ?? [], []);

    /// <summary>
    /// A chain and its levers, named directly.
    /// </summary>
    public static StoryKeys Of(IReadOnlyList<string> pathKeys, IReadOnlyList<string> sideLeafKeys) =>
        new(pathKeys ?? [], sideLeafKeys ?? []);

    /// <summary>
    /// Every key this finding is about, in one order for every consumer: the chain root-first, then the levers in the engine's
    /// severity order, each key once (ordinal). A lever can also be a hop on another finding's chain, and a recommendation row that
    /// appeared twice would read as two suggestions.
    /// </summary>
    public IEnumerable<string> All =>
        PathKeys.Concat(SideLeafKeys).Distinct(StringComparer.Ordinal);

    /// <summary>The chain as a set, for the drill-down collectors' "is this key on the path" tests.</summary>
    public HashSet<string> PathKeySet() => PathKeys.ToHashSet(StringComparer.Ordinal);
}
