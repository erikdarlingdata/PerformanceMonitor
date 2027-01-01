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
/// Moves each <c>ANOMALY_*</c> story's <see cref="AnalysisStory.IncidentId"/> onto the regular finding for the same symptom in the same
/// run, so it is not a separate card and e-mail. Runs after <see cref="InferenceEngine.ClusterIntoIncidents"/> and
/// <see cref="IncidentId.StampClusters"/> and before mute filtering, in all three analysis services.
/// <para>Fold only the incident tag, no suppression or graph edges (broad edges over-merge through THREADPOOL). The family map mirrors
/// <see cref="FactCollectorHelpers.WaitFamilyKey"/>. Targets are indexed by the whole <see cref="AnalysisStory.Path"/>, since a mapped
/// key is often not the root. The parent must be in the same database (server-scoped = empty string).</para>
/// <para>#3704: a maintenance-family anomaly also tries <c>RUNNING_JOBS</c> last (#3632 declined other edges), and the folded anomaly
/// names the job in its frozen Investigation, since the job card may be under the notify threshold.</para>
/// <para>Stateless. The one-argument <c>Reconcile</c> serves the frozen Dashboard twin (#6973) and writes no sentence.</para>
/// </summary>
public static class AnomalyIncidentReconciler
{
    /// <summary>
    /// Maps a server-scoped <c>ANOMALY_*</c> root key to the regular fact key(s) that describe the same event, in priority
    /// order (the anomaly folds into the first family with a same-database parent this run).
    /// <c>ANOMALY_WAIT_PROFILE</c> is resolved separately (<see cref="ResolveFamilies"/>). Keys absent from this map have no
    /// regular counterpart and stay solo.
    /// </summary>
    private static readonly Dictionary<string, string[]> AnomalyToFamilies = new(StringComparer.Ordinal)
    {
        ["ANOMALY_CPU_SPIKE"] = ["CPU_SQL_PERCENT", "CPU_SPIKE"],
        ["ANOMALY_READ_LATENCY"] = ["IO_READ_LATENCY_MS"],
        ["ANOMALY_WRITE_LATENCY"] = ["IO_WRITE_LATENCY_MS"],
        ["ANOMALY_MEMORY_PRESSURE"] = ["RESOURCE_SEMAPHORE"],
        ["ANOMALY_BLOCKING_SPIKE"] = ["BLOCKING_EVENTS"],
        ["ANOMALY_DEADLOCK_SPIKE"] = ["DEADLOCKS"],
    };

    /// <summary>The regular fact keys that describe the same event as this anomaly; none when it has no counterpart.</summary>
    internal static IReadOnlyList<string> StandardFactsOf(string anomalyKey)
        => AnomalyToFamilies.TryGetValue(anomalyKey, out var families)
            || PgTargetFactKeys.AnomalyToFamilies.TryGetValue(anomalyKey, out families)
                ? families
                : [];

    /// <summary>
    /// #3704: the three regular symptom keys whose graph edge points at <c>RUNNING_JOBS</c>
    /// (<c>RelationshipGraph.BuildMaintenanceEdges</c>, #3632). An anomaly in one of these families gains
    /// <see cref="JobKey"/> as its last fold-target candidate. A literal list because the reconciler is static and
    /// graph-less. A test pins that every member has a maintenance edge onto the job and no other mapped family does.
    /// </summary>
    internal static readonly IReadOnlySet<string> MaintenanceFamilies =
        new HashSet<string>(StringComparer.Ordinal) { "SCH_M", "IO_WRITE_LATENCY_MS", "WRITELOG" };

    /// <summary>The long-running-job fact key — the maintenance edges' destination and this arm's extra fold target.</summary>
    internal const string JobKey = "RUNNING_JOBS";

    /// <summary>
    /// A marker every appended job sentence starts with, so the append is idempotent (a second pass over
    /// the same stories writes nothing) and a test can find the sentence without pinning its whole prose.
    /// </summary>
    internal const string JobSentenceMarker = "RUNNING_JOBS fired in the same window";

    /// <summary>
    /// Rewrites the incident id of each <c>ANOMALY_*</c> story that has a same-run, same-database regular parent onto that
    /// parent's incident id. No-op when there are fewer than two non-absolution stories or no regular stories to fold into.
    /// It cannot name the job because it is not given the facts, so it remains only for the frozen Dashboard source zip.
    /// </summary>
    public static void Reconcile(IReadOnlyList<AnalysisStory> stories) =>
        Reconcile(stories, facts: null);

    /// <summary>
    /// Rewrites the incident id of each <c>ANOMALY_*</c> story that has a same-run, same-database regular parent. A maintenance-family
    /// anomaly joining the fired <c>RUNNING_JOBS</c> incident also names the job in its StoryText (#3704). <paramref name="facts"/> is
    /// read only for that fact, and null skips the sentence.
    /// </summary>
    public static void Reconcile(IReadOnlyList<AnalysisStory> stories, IReadOnlyList<Fact>? facts)
    {
        if (stories is null)
            return;

        var incidentStories = stories.Where(s => s is not null && !s.IsAbsolution).ToList();
        if (incidentStories.Count < 2)
            return;

        // Index the regular (non-anomaly) stories by (fact key, database) over every key the story consumed, not just its root.
        // A mapped family key is often a non-root member of a larger story, and BuildStories consumes each fact into one story,
        // so this cannot over-fold. The database is normalized (null/empty -> "") so a server-scoped anomaly matches on "" and a
        // db-scoped one only matches its own database. If two stories share a (key, db), keep the highest-severity one.
        var regularByKey = new Dictionary<(string Key, string Db), AnalysisStory>();
        foreach (var s in incidentStories)
        {
            if (IsAnomaly(s.RootFactKey))
                continue; // an anomaly-rooted story is never a fold target — anomalies fold into REGULAR findings

            var db = s.DatabaseName ?? string.Empty;
            foreach (var key in FoldKeys(s))
            {
                var mapKey = (key, db);
                if (!regularByKey.TryGetValue(mapKey, out var existing) || s.Severity > existing.Severity)
                    regularByKey[mapKey] = s;
            }
        }

        if (regularByKey.Count == 0)
            return;

        // #3704: the incident ids that carry the job: every regular story with RUNNING_JOBS on its path, and every story
        // stamped with the same id by ClusterIntoIncidents (a lone SCH_M story unions onto the job across its own edge). The set
        // is empty whenever the job did not fire, because a quiet RUNNING_JOBS scores 0 and is consumed by nothing.
        var jobIncidentIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (var s in incidentStories)
        {
            if (!IsAnomaly(s.RootFactKey) && !string.IsNullOrEmpty(s.IncidentId) && FoldKeys(s).Contains(JobKey))
                jobIncidentIds.Add(s.IncidentId);
        }

        // The job fact, when the caller passed the run's facts and it FIRED (the #3632 predicate, base
        // severity above zero — one job running past its own history). Read once; it names the job for
        // every folded anomaly. Null when the facts were not passed, the fact is absent, or it is quiet —
        // in the last two cases jobIncidentIds is empty as well, by construction, so nothing is written.
        var jobFact = facts?.FirstOrDefault(f => f is not null && f.Key == JobKey && f.BaseSeverity > 0);

        foreach (var anomaly in incidentStories)
        {
            if (!IsAnomaly(anomaly.RootFactKey))
                continue;

            var db = anomaly.DatabaseName ?? string.Empty;
            var families = ResolveFamilies(anomaly);
            var isMaintenance = families.Any(MaintenanceFamilies.Contains);

            // #3704: a maintenance-family anomaly tries its own family first (a fired regular symptom is the closer parent) and the
            // job last, which covers the case where no regular symptom fired and only the job story named the event.
            var candidates = isMaintenance ? families.Append(JobKey) : families;

            foreach (var family in candidates)
            {
                // Fold into the FIRST candidate family that has a real parent in the SAME database
                // carrying an id. Never overwrite a solo anomaly's id with an empty one (StampClusters
                // always assigns a non-empty id, so that guard is belt-and-suspenders).
                if (regularByKey.TryGetValue((family, db), out var parent) && !string.IsNullOrEmpty(parent.IncidentId))
                {
                    anomaly.IncidentId = parent.IncidentId;
                    break;
                }
            }

            // #3704: say the job's name on the anomaly that now shares its incident. Only a maintenance-
            // family anomaly (the CPU spike that happens to union into a wide incident is not the job's
            // card), only an incident that carries the job, and only when the fact is in hand to name it.
            if (isMaintenance && jobFact is not null && jobIncidentIds.Contains(anomaly.IncidentId))
                AppendJobSentence(anomaly, jobFact);
        }
    }

    /// <summary>
    /// Appends the sentence tying a folded anomaly to the fired job into its frozen <c>{h,i,r}</c> Investigation, naming the job when
    /// <see cref="Fact.ObjectName"/> has it (#3653). The wording matches <c>FactAdvice</c>'s <c>LinkedJobClause</c>. Idempotent on the
    /// marker. A non-frozen StoryText is left alone.
    /// </summary>
    private static void AppendJobSentence(AnalysisStory anomaly, Fact jobFact)
    {
        var advice = FactAdvice.TryReadStoryText(anomaly.StoryText);
        if (advice is null || advice.Investigation.Contains(JobSentenceMarker, StringComparison.Ordinal))
            return;

        var name = string.IsNullOrEmpty(jobFact.ObjectName) ? null : jobFact.ObjectName;
        var sentence = name is null
            ? $" {JobSentenceMarker}, an Agent job was running well past its normal duration (the Running Jobs view names it), so this anomaly and that job are ONE incident, not two: a long index rebuild, CHECKDB or reload drives exactly this write, log-flush and schema-lock pressure, and moving or shortening the job is the fix for both cards."
            : $" {JobSentenceMarker}, Agent job `{name}` was running well past its normal duration, so this anomaly and that job are ONE incident, not two: a long index rebuild, CHECKDB or reload drives exactly this write, log-flush and schema-lock pressure, and moving or shortening the job is the fix for both cards.";

        anomaly.StoryText = FactAdvice.SerializeForStoryText(advice with { Investigation = advice.Investigation + sentence });
    }

    /// <summary>
    /// Every fact key a regular story consumed: its full <see cref="AnalysisStory.Path"/>, so a family key that is a non-root
    /// member is still indexable. Falls back to the root key when a story carries no path.
    /// </summary>
    private static IEnumerable<string> FoldKeys(AnalysisStory story)
    {
        if (story.Path is { Count: > 0 })
            return story.Path;
        return string.IsNullOrEmpty(story.RootFactKey)
            ? Array.Empty<string>()
            : new[] { story.RootFactKey };
    }

    private static bool IsAnomaly(string? key) =>
        key is not null && key.StartsWith("ANOMALY_", StringComparison.Ordinal);

    /// <summary>
    /// The regular-finding family key(s) an anomaly story may fold into, in priority order, or an empty list when it has no
    /// regular counterpart. <c>ANOMALY_WAIT_PROFILE</c> resolves to the family of its dominant <c>contrib_&lt;TYPE&gt;</c>
    /// driver and <c>ANOMALY_CPU_SPIKE</c> to both CPU families (sustained then burst).
    /// </summary>
    private static string[] ResolveFamilies(AnalysisStory anomaly)
    {
        if (string.Equals(anomaly.RootFactKey, "ANOMALY_WAIT_PROFILE", StringComparison.Ordinal))
        {
            var family = DominantWaitFamily(anomaly.RootFactMetadata);
            return family is null ? Array.Empty<string>() : new[] { family };
        }

        /* #3691 (v1 residue): the PostgreSQL wait profile gets the SQL Server profile's treatment above —
           resolved per story from its dominant contributor, not from a static map — with the resolution
           living beside the PostgreSQL vocabulary (WaitKey is the only thing that knows how a contributor
           name becomes a PG_WAIT_* key). One arm here, so the wait family's shape stays in its own file; the
           predicate (lane 24) admits both instruments — the Aurora profile and the stock SAMPLED one — which stamp
           the same contributor metadata and fold onto the same PG_WAIT_* cards. */
        if (PgTargetFactKeys.IsWaitProfileAnomaly(anomaly.RootFactKey))
            return PgTargetFactKeys.WaitProfileFamilies(anomaly.RootFactMetadata);

        if (AnomalyToFamilies.TryGetValue(anomaly.RootFactKey, out var families))
            return families;

        /* #3542: the PostgreSQL-target anomalies register their parents in PgTargetFactKeys.AnomalyToFamilies
           (ANOMALY_PG_DEADLOCK_RATE -> PG_DEADLOCK_RATE and so on) — one lookup here, so the content lanes
           add a parent in the shared keys file and never edit this map. A key in neither map stays solo. */
        return PgTargetFactKeys.AnomalyToFamilies.TryGetValue(anomaly.RootFactKey, out var pgFamilies)
            ? pgFamilies
            : Array.Empty<string>();
    }

    /// <summary>
    /// The wait family of the <c>ANOMALY_WAIT_PROFILE</c>'s dominant (largest-ms) <c>contrib_&lt;TYPE&gt;</c> metadata entry,
    /// mapped through <see cref="FactCollectorHelpers.WaitFamilyKey"/> to match the grouped regular wait fact. Ties break by
    /// ordinal type name. A contributor whose <c>bar_excluded_&lt;TYPE&gt;</c> marker is 1 (the Azure young-baseline bar left
    /// that wait out) is skipped unless every contributor is marked. Null when there is no <c>contrib_</c> metadata.
    /// </summary>
    internal static string? DominantWaitFamily(Dictionary<string, double>? metadata)
    {
        if (metadata is null || metadata.Count == 0)
            return null;

        const string prefix = "contrib_";
        string? dominantType = null;
        var dominantValue = double.NegativeInfinity;
        string? excludedType = null;
        var excludedValue = double.NegativeInfinity;

        foreach (var kv in metadata)
        {
            if (!kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                continue;

            var type = kv.Key.Substring(prefix.Length);
            if (PerformanceMonitor.Analysis.Baselines.AnomalyThresholds.IsBarExcluded(metadata, type))
            {
                if (excludedType is null
                    || kv.Value > excludedValue
                    || (kv.Value == excludedValue && string.CompareOrdinal(type, excludedType) < 0))
                {
                    excludedValue = kv.Value;
                    excludedType = type;
                }
                continue;
            }
            if (dominantType is null
                || kv.Value > dominantValue
                || (kv.Value == dominantValue && string.CompareOrdinal(type, dominantType) < 0))
            {
                dominantValue = kv.Value;
                dominantType = type;
            }
        }

        dominantType ??= excludedType;
        return dominantType is null ? null : FactCollectorHelpers.WaitFamilyKey(dominantType);
    }
}
