using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Computes the stable, trackable incident id for an analysis run. v1 treats one run (one time window) as one
/// incident, so every non-absolution finding in the run shares the id. The id fingerprints the run's primary
/// (highest-severity) finding, its root key and database scoped to the server, so the same recurring incident keeps the
/// same id across runs instead of a per-run GUID.
///
/// <para>Finer time-clustering within a run and cross-database focus are later slices. Nothing reads the id for
/// behavior yet.</para>
/// </summary>
public static class IncidentId
{
    /// <summary>
    /// Stamps each incident component with its own id, the primary fingerprint of that component
    /// (see <see cref="InferenceEngine.ClusterIntoIncidents"/>), so the surface renders one report per real incident
    /// instead of lumping a run's unrelated problems together. Refines <see cref="StampStories"/>.
    /// </summary>
    public static void StampClusters(
        string serverName, IReadOnlyList<IReadOnlyList<AnalysisStory>> components)
    {
        if (components is null)
            return;
        foreach (var component in components)
            StampStories(serverName, component);
    }

    /// <summary>
    /// Stamps a single incident's id onto every non-absolution story in the group. No-op for an
    /// empty / absolution-only group. Used per-component by <see cref="StampClusters"/>.
    /// </summary>
    public static void StampStories(string serverName, IReadOnlyList<AnalysisStory> stories)
    {
        if (stories is null)
            return;

        var incidentStories = stories.Where(s => s is not null && !s.IsAbsolution).ToList();
        if (incidentStories.Count == 0)
            return;

        var id = Compute(serverName, incidentStories);
        foreach (var s in incidentStories)
            s.IncidentId = id;
    }

    /// <summary>
    /// The fingerprint of a run's incident: server + the primary (highest-severity, root-key-tiebroken)
    /// story's root key + database. Stable across runs for the same recurring primary problem.
    /// </summary>
    public static string Compute(string serverName, IReadOnlyList<AnalysisStory> incidentStories)
    {
        var primary = incidentStories
            .OrderByDescending(s => s.Severity)
            .ThenBy(s => s.RootFactKey, StringComparer.Ordinal) // deterministic on ties
            .First();

        var seed = (serverName ?? string.Empty) + "|" + primary.RootFactKey + "|" + (primary.DatabaseName ?? string.Empty);
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        return Convert.ToHexString(bytes).ToLowerInvariant()[..16];
    }
}
