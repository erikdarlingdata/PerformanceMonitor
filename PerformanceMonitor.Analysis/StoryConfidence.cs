/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Story confidence as an evidence statistic (#3538 A6), and the read-time description of what a given confidence value rests on.
/// <para>Confidence is corroboration, not path shape: a path-shape statistic gives a lone uncorroborated symptom the highest
/// confidence the engine can express. Two terms, each in [0, 1], over a floor for the symptom itself: the amplifier share
/// (matched / defined amplifiers for the root fact, the engine's own "if this is real, X should also be true" checks) and the
/// path depth ((n - 1) / n for an n-node path, each traversed edge being a fired predicate onto a fact that itself scored).</para>
/// <para><c>confidence = 0.20 + 0.48 x amplifier share + 0.32 x path depth</c> when the root has an amplifier catalogue, else
/// <c>0.20 + 0.80 x path depth</c>. The 0.20 floor is the fired symptom itself. The amplifier term weighs more because those
/// checks are hand-written against what distinguishes a real instance, while a graph edge fires on presence more often. No
/// catalogue is the absence of evidence and scores neutrally, while a catalogue whose checks all came back false is evidence
/// against and scores down. The weights are design constants, not measurements, and the tests pin the ordering. The formula is
/// monotonic and never exactly 1.0, because path depth never reaches 1.</para>
/// <para><b>Legacy rows without a schema change.</b> The persisted <c>confidence</c> column keeps its name, and rows written by
/// the path-shape formula keep their values. The basis is re-derived at read time from the value and path length, which is sound
/// because the two formulas' ranges are disjoint at every path length (legacy: 1.0 for n = 1, else (n - 1)/n), pinned
/// exhaustively over every path length up to <see cref="MaxPathNodes"/>. <see cref="DescribeBasis"/> labels a value equal to
/// its path-shape number as <c>path-shape (pre-#3538)</c> and everything else as corroboration-derived. The two
/// by-construction 1.0s (absolution, the same-statement pileup detector) are named by root key so they are never mislabelled as
/// legacy.</para>
/// </summary>
public static class StoryConfidence
{
    /// <summary>
    /// The longest story path <see cref="InferenceEngine.BuildStories"/> can produce: the root plus
    /// <see cref="InferenceEngine.MaxPathDepth"/> hops. The exhaustive pins enumerate to this bound so the no-collision guarantee
    /// covers every path the engine can build.
    /// </summary>
    public const int MaxPathNodes = InferenceEngine.MaxPathDepth + 1;

    /// <summary>The fired symptom itself — a measured value crossed a threshold. Never 0.</summary>
    public const double Floor = 0.20;

    /// <summary>Weight of the matched-amplifier share when the root has a catalogue.</summary>
    public const double AmplifierWeight = 0.48;

    /// <summary>Weight of the path-depth term when the root has a catalogue.</summary>
    public const double PathWeight = 0.32;

    /// <summary>Weight of the path-depth term when the root has NO amplifier catalogue (the amplifier
    /// term's share is folded in rather than forfeited — see the class remarks).</summary>
    public const double UncataloguedPathWeight = AmplifierWeight + PathWeight;

    /// <summary>The same-statement pileup detector's root key — its stories carry 1.0 by construction
    /// (a directly observed convoy against its own baseline), not by this formula and not by the
    /// legacy one. Named here so <see cref="DescribeBasis"/> can say so instead of calling it legacy.</summary>
    public const string PileupRootKey = "SAME_STATEMENT_PILEUP";

    /// <summary>The absolution story's root key (see <see cref="InferenceEngine.BuildStories"/>).</summary>
    public const string AbsolutionRootKey = "server_health";

    /// <summary>
    /// Computes a story's confidence from its root fact's amplifier results and its path length. FactScorer must have run first:
    /// <see cref="Fact.AmplifierResults"/> is populated there and is empty for a key with no catalogue (the uncatalogued arm). A
    /// null root is scored as uncatalogued.
    /// </summary>
    public static double Compute(Fact? rootFact, int pathLength)
    {
        var results = rootFact?.AmplifierResults;
        var defined = results?.Count ?? 0;
        var matched = results?.Count(r => r.Matched) ?? 0;
        return Compute(matched, defined, pathLength);
    }

    /// <summary>
    /// The pure arithmetic, exposed so the pins can enumerate it. <paramref name="pathLength"/> below
    /// 1 is treated as 1 (a story has at least its root).
    /// </summary>
    public static double Compute(int matchedAmplifiers, int definedAmplifiers, int pathLength)
    {
        var n = Math.Max(1, pathLength);
        var pathDepth = (n - 1.0) / n;
        if (definedAmplifiers <= 0)
            return Floor + UncataloguedPathWeight * pathDepth;

        var share = Math.Clamp((double)matchedAmplifiers / definedAmplifiers, 0.0, 1.0);
        return Floor + AmplifierWeight * share + PathWeight * pathDepth;
    }

    /// <summary>
    /// The value the path-shape formula produced for a path of <paramref name="factCount"/> nodes: 1.0 for a lone symptom,
    /// (n - 1)/n otherwise. Kept only to recognise a persisted row as legacy at read time, never to score.
    /// </summary>
    public static double LegacyPathShape(int factCount)
    {
        var n = Math.Max(1, factCount);
        return n == 1 ? 1.0 : (n - 1.0) / n;
    }

    /// <summary>
    /// True when <paramref name="confidence"/> is exactly the legacy path-shape number for <paramref name="factCount"/> nodes. Exact
    /// to 1e-9: the two formulas' ranges are disjoint (class remarks), so equality is the test.
    /// </summary>
    public static bool IsLegacyPathShape(double confidence, int factCount) =>
        Math.Abs(confidence - LegacyPathShape(factCount)) < 1e-9;

    /// <summary>
    /// The <c>confidence_basis</c> string both MCP SKUs publish beside <c>confidence</c>: what the number rests on, in words an
    /// agent can act on, derived from the finding's own shape so a legacy path-shape row is labelled as such. One sentence per arm:
    /// the two by-construction 1.0s (named by root key), a legacy path-shape row, and a corroboration-derived value.
    /// </summary>
    public static string DescribeBasis(string? rootFactKey, double confidence, int factCount)
    {
        if (string.Equals(rootFactKey, AbsolutionRootKey, StringComparison.Ordinal))
            return "absolution: every fact was scored and none rooted a finding; 1.0 by construction, not an evidence score.";

        if (string.Equals(rootFactKey, PileupRootKey, StringComparison.Ordinal))
            return "detector-measured: the same-statement pileup is observed directly (concurrent sessions on one statement against that statement's own duration baseline), so it carries 1.0 by construction rather than by the corroboration formula.";

        if (IsLegacyPathShape(confidence, factCount))
            return "path-shape (older confidence formula): this row was persisted when confidence was (n-1)/n over the story path with a lone symptom at 1.0, a path-length statistic, NOT an evidence score; it is not comparable to corroboration-derived values and a lone-symptom 1.0 here means UNCORROBORATED.";

        var n = Math.Max(1, factCount);
        return $"corroboration: 0.20 for the fired symptom + up to 0.48 for the share of the root fact's amplifier checks that matched + up to 0.32 for path depth ((n-1)/n over the {n}-node story path; a root with no amplifier catalogue earns the full 0.80 from path depth). A lone uncorroborated symptom scores 0.20; a fully corroborated deep chain approaches but never reaches 1.0.";
    }
}
