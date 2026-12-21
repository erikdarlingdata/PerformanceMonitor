using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Greedy traversal engine that builds analysis stories from scored facts and the relationship graph. It starts at the
/// highest-severity fact, follows the edge to the highest-severity unvisited destination until a leaf, and the path is
/// the story. Traversed facts are marked consumed and it repeats from the next highest, stopping below 0.5 severity.
/// </summary>
public class InferenceEngine
{
    /// <summary>The severity an incident fact must clear to root a story. Internal because the scorer and
    /// the relationship graphs read it as the bar a PEER fact must clear to corroborate or link
    /// another (<see cref="FactScorer.ClearsRootBar"/>, #7464).</summary>
    internal const double MinimumSeverityThreshold = 0.5;
    /// <summary>Hops the greedy traversal will follow from a root before it stops (a safety limit); the
    /// longest story path is therefore this plus the root — <see cref="StoryConfidence.MaxPathNodes"/>.</summary>
    internal const int MaxPathDepth = 10;

    /// <summary>
    /// Config-advisory fact keys that root a finding at any positive severity, bypassing MinimumSeverityThreshold. A
    /// standing misconfiguration (RCSI off, auto-shrink on, MAXDOP at a silly default) is an advisory the operator should
    /// see regardless of load. The severity-ordered <c>consumed</c> traversal still suppresses duplicates: a
    /// higher-severity incident story that consumes the config fact (CXPACKET to CONFIG_MAXDOP, LCK_M_S to DB_CONFIG)
    /// wins, and only an unconsumed config fact roots a standalone recommendation.
    /// </summary>
    private static readonly HashSet<string> ConfigAdvisoryRootKeys = new(StringComparer.Ordinal)
    {
        "DB_CONFIG",
        "QUERY_STORE_ERROR",
        "SERVER_CONFIG",
        "FILE_AUTOGROWTH_PERCENT",
        "TEMPDB_FILE_SETUP",
        // WS3: bad server-level config. Each per-setting CONFIG_* fact scores 0.4 ONLY when
        // bad (FactScorer) and roots its own standalone advisory card here, bypassing the 0.5
        // incident threshold — a standing misconfig should surface on a quiet, healthy server.
        "CONFIG_MAXDOP",
        "CONFIG_CTFP",
        "CONFIG_MAX_MEMORY_MB",
        "CONFIG_MIN_MAX_MEMORY_NARROW",
        // batch-2b: priority boost / lightweight pooling enabled — Dashboard WARNINGs. Score the
        // WARNING band (0.9, FactScorer) and root a standalone card here so a rare, clearly-wrong
        // scheduling setting surfaces on a quiet, healthy server (redundant with the 0.5 incident
        // threshold at 0.9, but keeps every CONFIG_* fact in one rooting set).
        "CONFIG_PRIORITY_BOOST",
        "CONFIG_LIGHTWEIGHT_POOLING",
        // WS5: server-health advisories (advise-only). Each scores its 0.4 advisory base only when
        // bad (FactScorer) and roots its own standalone card here, bypassing the 0.5 incident
        // threshold — a standing server-health gap should surface on a quiet, healthy server.
        "CONFIG_IFI_DISABLED",
        "CONFIG_LPIM_DISABLED",
        "SERVER_MEMORY_DUMPS",
        // WS4: plan-XML advisories (advise-only) parsed from the top collected query plans —
        // missing indexes and actionable plan warnings each root their own standalone advisory card.
        "MISSING_INDEX",
        "PLAN_WARNING",
        // Tier-2: plan-cache single-use bloat is a standing cache-composition state, so it roots its own advisory card at
        // any positive severity, like a standing misconfig. FactScorer scores it at >= 0.5 behind a size guard.
        "PLAN_CACHE_BLOAT",
        // #3653 A10 (Q2): a server configuration change observed inside the pass window, with the +-4 h before/after
        // compare frozen on the fact. Rooted at ConfigChangeAttribution.InformationSeverity (0.25), below the 0.5 incident
        // threshold, so it must be listed here to become a story. The fact is built after ScoreAll with its severity
        // preset. It has no graph edges, so it is always a one-node story and its own incident.
        ConfigChangeAttribution.FactKey,
    };

    private readonly RelationshipGraph _graph;

    public InferenceEngine(RelationshipGraph graph)
    {
        _graph = graph;
    }

    /// <summary>
    /// Builds analysis stories by traversing the relationship graph
    /// starting from the highest-severity facts.
    /// </summary>
    public List<AnalysisStory> BuildStories(List<Fact> facts)
    {
        var stories = new List<AnalysisStory>();
        var factsByKey = facts
            .Where(f => f.Severity > 0)
            .ToFactLookup();
        var consumed = new HashSet<string>();

        // Process facts in severity order. Incident facts must clear 0.5 to root. Config-advisory facts root at any
        // positive severity so a standing misconfig (RCSI-off is base 0.3) surfaces on a quiet server. Severity ordering
        // and `consumed` keep an incident story from being shadowed by, or duplicating, its config leaf.
        /* #3542: the PostgreSQL-target advisory roots live in PgTargetFactKeys.ConfigAdvisoryRoots (the
           CONFIG_PG_* convention checks and the pg_posture keys, D5/D6) and are consulted through this one
           delegating check, so the content lanes register a root in the shared keys file and never edit
           this set again. */
        var entryPoints = facts
            .Where(f => f.Severity >= MinimumSeverityThreshold
                     || (IsConfigAdvisoryRoot(f.Key) && f.Severity > 0))
            .OrderByDescending(f => f.Severity)
            .ToList();

        foreach (var entryFact in entryPoints)
        {
            if (consumed.Contains(entryFact.Key))
                continue;

            var path = Traverse(entryFact.Key, factsByKey, consumed);

            // Mark all facts in this path as consumed
            foreach (var node in path)
                consumed.Add(node);

            /* #3691: the config levers hanging off this path that the single-edge walk could not reach. Swept
               AFTER the path is consumed (so the "not on the path" test is the same `consumed` lookup) and
               BEFORE BuildStory, which carries them on the story beside the path. */
            var sideLeafKeys = SweepSideLeaves(path, factsByKey, consumed);

            var story = BuildStory(path, factsByKey, sideLeafKeys);
            /* #7084: the window figures the page floor reads, taken from ALL facts (a CPU fact under the scoring bar is not in factsByKey). */
            story.PageEvidence = FindingPageFloor.Evidence(path, facts);
            stories.Add(story);
        }

        // Check for absolution — if no stories were generated at all
        if (stories.Count == 0 && facts.Count > 0)
        {
            stories.Add(new AnalysisStory
            {
                RootFactKey = "server_health",
                RootFactValue = 0,
                Severity = 0,
                // 1.0 by construction, not by evidence arithmetic: an absolution is the statement that
                // every fact was scored and none rooted, which is exactly as certain as the scoring
                // pass itself. StoryConfidence.DescribeBasis names this arm so a reader never mistakes
                // it for the legacy path-shape 1.0 (#3538 A6).
                Confidence = 1.0,
                Category = "absolution",
                Path = ["server_health"],
                StoryPath = "server_health",
                StoryPathHash = ComputeHash("server_health"),
                StoryText = string.Empty,
                IsAbsolution = true
            });
        }

        return stories;
    }

    /// <summary>
    /// Greedy traversal from an entry point through the relationship graph.
    /// Returns the path as a list of fact keys.
    /// </summary>
    private List<string> Traverse(string startKey,
        Dictionary<string, Fact> factsByKey,
        HashSet<string> consumed)
    {
        var path = new List<string> { startKey };
        var visited = new HashSet<string> { startKey };
        var current = startKey;

        for (var depth = 0; depth < MaxPathDepth; depth++)
        {
            var activeEdges = _graph.GetActiveEdges(current, factsByKey);

            // Filter to destinations not already in this path and not consumed by prior stories
            var candidates = activeEdges
                .Where(e => !visited.Contains(e.Destination) && !consumed.Contains(e.Destination))
                .Where(e => factsByKey.ContainsKey(e.Destination))
                .OrderByDescending(e => factsByKey[e.Destination].Severity)
                .ToList();

            if (candidates.Count == 0)
                break; // Leaf node — no more edges to follow

            var best = candidates[0];
            path.Add(best.Destination);
            visited.Add(best.Destination);
            current = best.Destination;
        }

        return path;
    }

    /// <summary>
    /// Whether a fact key roots a standalone advisory card at any positive severity: this engine's
    /// <see cref="ConfigAdvisoryRootKeys"/> plus the PostgreSQL-target arm (<see cref="PgTargetFactKeys.IsConfigAdvisoryRoot"/>).
    /// This is only the entry-point question (may this fact root below 0.5?). <see cref="IsConfigAdvisoryFact"/> is the
    /// wider question the side-leaf sweep asks.
    /// </summary>
    internal static bool IsConfigAdvisoryRoot(string key) =>
        ConfigAdvisoryRootKeys.Contains(key) || PgTargetFactKeys.IsConfigAdvisoryRoot(key);

    /// <summary>
    /// Whether a fact is a config advisory (a standing setting whose card recommends changing a knob) as opposed to an
    /// incident fact. This is the class <see cref="SweepSideLeaves"/> may consume, and it is wider than
    /// <see cref="IsConfigAdvisoryRoot"/>.
    ///
    /// <para>The root set follows D5: a convention check (a knob at its shipped default) may root on a quiet server, and
    /// an evidence-gated check (<c>work_mem</c>, <c>maintenance_work_mem</c>) may not. But an evidence-gated knob that got
    /// its evidence is the orphan this exists to fix: <c>CONFIG_PG_MAINT_WORK_MEM</c> takes the 0.4 base from the backlog
    /// ratio and the co-fire amplifier lifts it to 0.6, so it roots a one-node card without consulting the root set.</para>
    ///
    /// <para>The test is by source: a settings source (<see cref="PgTargetSources.ConfigSource"/>,
    /// <see cref="PgTargetSources.PostureSource"/>, or the SQL Server <c>config</c> and <c>database_config</c>
    /// collectors) unioned with the advisory-root set, which catches advisory keys on a measurement source
    /// (<c>MISSING_INDEX</c>, <c>PLAN_WARNING</c>, <c>PLAN_CACHE_BLOAT</c>, <c>CONFIG_PG_AUTOVACUUM_DISABLED</c>). A source
    /// cannot drift like a key list, and no measured symptom is emitted on a settings source.</para>
    /// </summary>
    private static bool IsConfigAdvisoryFact(Fact fact) =>
        FactKinds.IsSettingsSource(fact.Source)
        || IsConfigAdvisoryRoot(fact.Key);

    /// <summary>
    /// Collects the config-advisory facts that hang off any node on <paramref name="path"/> by an active edge the greedy
    /// walk did not follow, and marks them consumed so they do not root a card of their own (#3691).
    ///
    /// <para><see cref="Traverse"/> follows the single highest-severity active edge from each node. A mid-path node can
    /// have two: the vacuum backlog reaches the wraparound trend and also <c>CONFIG_PG_MAINT_WORK_MEM</c>, the lever that
    /// bounds how much backlog one pass can clear. The walk never visits the lever, and a config-advisory key roots at any
    /// positive severity (<see cref="IsConfigAdvisoryRoot"/>), so it rooted its own one-node story at 0.6 next to the
    /// incident.</para>
    ///
    /// <para>Only config-advisory destinations (<see cref="IsConfigAdvisoryFact"/>). An incident-class side destination is
    /// a different story with its own symptom, advice and history that must keep its root (<see cref="ClusterIntoIncidents"/>
    /// re-merges it into one incident). A config advisory has no incident of its own. Widening this to any destination
    /// would silently delete findings.</para>
    ///
    /// <para>It does not extend the path (so the story hash and incident identity are stable), does not lift severity or
    /// confidence, and follows no edges out of a side leaf. Edge activity is read through
    /// <see cref="RelationshipGraph.GetActiveEdges"/>, the same call the traversal makes.</para>
    ///
    /// <para>Returns highest severity first, ties by ordinal key, so a pass is deterministic.</para>
    /// </summary>
    private List<string> SweepSideLeaves(List<string> path,
        Dictionary<string, Fact> factsByKey,
        HashSet<string> consumed)
    {
        List<string>? sideLeaves = null;

        foreach (var node in path)
        {
            foreach (var edge in _graph.GetActiveEdges(node, factsByKey))
            {
                var destination = edge.Destination;

                /* `consumed` already holds this path (the caller marked it before calling) and every prior
                   story's facts, so this one lookup is both "not on the path" and "not consumed" — and, as the
                   loop adds each leaf below, "not already swept from an earlier node on this same path". */
                if (consumed.Contains(destination))
                    continue;
                if (!factsByKey.TryGetValue(destination, out var fact) || fact.Severity <= 0)
                    continue;
                if (!IsConfigAdvisoryFact(fact))
                    continue;

                (sideLeaves ??= []).Add(destination);
                consumed.Add(destination);
            }
        }

        if (sideLeaves is null)
            return [];

        return sideLeaves
            .OrderByDescending(k => factsByKey[k].Severity)
            .ThenBy(k => k, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Builds an AnalysisStory from a traversal path and the config levers swept off it
    /// (<paramref name="sideLeafKeys"/>, see <see cref="SweepSideLeaves"/>).
    /// </summary>
    private static AnalysisStory BuildStory(List<string> path, Dictionary<string, Fact> factsByKey, List<string> sideLeafKeys)
    {
        var rootFact = factsByKey.GetValueOrDefault(path[0]);
        var leafKey = path.Count > 1 ? path[^1] : null;
        var leafFact = leafKey != null ? factsByKey.GetValueOrDefault(leafKey) : null;

        // Attribute THREADPOOL by its co-elevated cause so the finding's root key, which persists and which FactAdvice is
        // keyed on, carries parallel-vs-blocking. Only parallel-driven exhaustion is a MAXDOP/CTFP problem. Blocking-driven
        // exhaustion pins workers on blocked sessions and is fixed by clearing the blocking. The fact keeps its "THREADPOOL"
        // key (graph and amplifiers untouched). Only the finding's root key and story path are relabeled.
        var rootKey = path[0] == "THREADPOOL" ? ClassifyThreadpool(factsByKey) : path[0];
        var effectivePath = rootKey == path[0]
            ? path
            : path.Select((k, i) => i == 0 ? rootKey : k).ToList();

        /* The RENDERED path — a display string, and (through its hash) the mute/occurrence identity. #3859: it is
           no longer anybody's SOURCE for the fact keys. The typed effectivePath rides to the finding as PathKeys,
           so the drill-down collectors and next_tools read keys instead of splitting this string on the arrow at
           six sites; a key containing the arrow, or a change to this separator, used to corrupt all six silently.
           Change this join and the payload's story_path changes — which the SQL Server exit checks pin — but no
           consumer's key matching moves with it. */
        var storyPath = string.Join(" → ", effectivePath);
        var category = rootFact?.Source ?? "unknown";

        // Confidence is an EVIDENCE statistic (#3538 A6): how much of the corroboration the engine knows
        // to look for around this root actually showed up — the root fact's matched amplifier share plus
        // the depth of the graph path it traversed. See StoryConfidence for the formula, the worked
        // examples, and why a lone uncorroborated symptom now scores LOW rather than 1.0.
        var confidence = StoryConfidence.Compute(rootFact, path.Count);

        /* #3712: the two corroboration COMPONENTS the confidence just folded together, kept apart on the
           story so the notification layer can route on them by name. Read here, at the one place the root
           fact is in hand, rather than re-derived from the scalar downstream: the inverse of the formula
           is exact today (a lone symptom above the 0.20 floor has a matched check) and stops being exact
           the day a weight moves, which is the silent-bar-shift design point 1 of #3712 forbids. */
        var amplifierResults = rootFact?.AmplifierResults;
        var definedAmplifiers = amplifierResults?.Count ?? 0;
        var matchedAmplifiers = amplifierResults?.Count(r => r.Matched) ?? 0;

        /* #3691: the hops this traversal CONSUMED whose fact names a thing, so the root's card can say who was
           behind it. Consumption is the whole reason: a PG_IDLE_IN_TRANSACTION at 1.2 walked under a saturation
           root at 1.25 roots no card of its own, and the holder it named (application, role, database) reached no
           surface at all — the exit check's grep over the payload found nothing. Recorded HERE, off the raw path
           (the THREADPOOL relabel touches only the root, and the root is excluded — its own advice names it), from
           the same >0 working set the traversal walked; FactAdvice.PopulateStoryText renders the sentences.
           Which keys name something is FactIdentity's roster, per engine, so this line is engine-neutral. */
        var namedHops = FactIdentity.NamedHopsOf(path, factsByKey);

        return new AnalysisStory
        {
            RootFactKey = rootKey,
            // RootFactValue/LeafFactValue carry the fact's raw collected value (MAXDOP 0, a wait's fraction-of-period),
            // not its severity, which has its own field. They feed the MCP root_fact.value / leaf_fact.value contract and
            // the notification headline.
            RootFactValue = rootFact?.Value ?? 0,
            Severity = rootFact?.Severity ?? 0,
            Confidence = confidence,
            Category = category,
            Path = effectivePath,
            StoryPath = storyPath,
            StoryPathHash = ComputeHash(storyPath),
            StoryText = string.Empty,
            LeafFactKey = leafKey,
            LeafFactValue = leafFact?.Value,
            FactCount = path.Count,
            MatchedAmplifiers = matchedAmplifiers,
            DefinedAmplifiers = definedAmplifiers,
            IsAbsolution = false,
            RootFactMetadata = rootFact?.Metadata,
            /* #3691 lane 43: the root fact's ranked objects, beside its metadata and for the same consumer
               shape — the payload names them; nothing here re-sorts or trims the collector's rank. */
            RootFactRanked = rootFact?.Ranked ?? [],
            // Carry the root fact's database through so findings/recommendation cards can show it.
            DatabaseName = rootFact?.DatabaseName,
            NamedHops = namedHops,
            /* #3691: beside the path, not in it — FactCount above still counts the path, and the hash above is
               computed from the path alone, so this story's identity is what it was. */
            SideLeafKeys = sideLeafKeys
        };
    }

    /// <summary>
    /// Classifies a THREADPOOL root by its co-elevated cause so the persisted root key carries the attribution FactAdvice
    /// routes on. Parallel-driven (CXPACKET / high-DOP co-fired) is the only flavor MAXDOP/CTFP fixes. Blocking-driven
    /// is fixed by clearing the blocking. Returns the generic "THREADPOOL" when neither co-fired. A fact counts as
    /// co-fired only when it clears the root bar (<see cref="FactElevated"/>), since factsByKey holds every fact that
    /// scored above zero.
    /// </summary>
    private static string ClassifyThreadpool(Dictionary<string, Fact> factsByKey)
    {
        /* #9340: each half counts as elevated only when its fact clears the bar that roots a story by itself
           (FactScorer.ClearsRootBar: base severity at MinimumSeverityThreshold), not at any positive score: a few seconds of CX waits
           at DOP 1, or one short lock wait, scores above zero. */
        var parallel = FactElevated(factsByKey, "CXPACKET")
                    || FactElevated(factsByKey, "QUERY_HIGH_DOP");
        var blocking = FactElevated(factsByKey, "BLOCKING_EVENTS")
                    || FactElevated(factsByKey, "BLOCKING_CHAIN")
                    || FactElevated(factsByKey, "LCK");
        return (parallel, blocking) switch
        {
            (true, true) => "THREADPOOL_MIXED",
            (true, false) => "THREADPOOL_PARALLEL",
            (false, true) => "THREADPOOL_BLOCKING",
            _ => "THREADPOOL"
        };
    }

    /// <summary>#9340: true when the fact <paramref name="key"/> (a parallelism or a blocking fact) is present AND clears the bar that roots a story
    /// by itself (<see cref="FactScorer.ClearsRootBar"/>), so a trace score does not count as elevated.</summary>
    private static bool FactElevated(Dictionary<string, Fact> factsByKey, string key)
        => factsByKey.TryGetValue(key, out var fact) && FactScorer.ClearsRootBar(fact);

    /// <summary>
    /// Groups a run's stories into incidents (causally related stories) via connected components over the relationship
    /// graph's active edges. The greedy traversal in <see cref="BuildStories"/> follows one edge per node, so it splits a
    /// root cause across stories (a PLAN_REGRESSION that is a facet of the CPU incident), and this re-merges them. Two
    /// graph families merge only when a bridge edge fires (THREADPOOL to LCK when both are elevated), and an independent
    /// finding stays its own incident.
    ///
    /// <para>Absolution stories are excluded. A lone story is a one-member incident. The facts a story owns are its
    /// <see cref="AnalysisStory.Path"/> keys, normalized for the THREADPOOL relabel (the story path carries
    /// THREADPOOL_PARALLEL while the graph uses the base key, see <see cref="ClassifyThreadpool"/>).</para>
    /// </summary>
    public List<List<AnalysisStory>> ClusterIntoIncidents(IReadOnlyList<AnalysisStory> stories, List<Fact> facts)
    {
        var incidentStories = (stories ?? [])
            .Where(s => s is not null && !s.IsAbsolution)
            .ToList();
        if (incidentStories.Count <= 1)
            return incidentStories.Select(s => new List<AnalysisStory> { s }).ToList();

        // Same >0 working set BuildStories used, so the edge predicates evaluate identically.
        var factsByKey = (facts ?? []).Where(f => f.Severity > 0).ToFactLookup();

        // Each fact (normalized) is consumed by exactly one story; map it to that story's index.
        var owner = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < incidentStories.Count; i++)
            foreach (var key in incidentStories[i].Path)
                owner[NormalizeKey(key)] = i;

        // Union-find over story indices.
        var parent = Enumerable.Range(0, incidentStories.Count).ToArray();
        int Find(int x) { while (parent[x] != x) { parent[x] = parent[parent[x]]; x = parent[x]; } return x; }
        void Union(int a, int b) { var ra = Find(a); var rb = Find(b); if (ra != rb) parent[ra] = rb; }

        for (var i = 0; i < incidentStories.Count; i++)
            foreach (var key in incidentStories[i].Path)
                foreach (var edge in _graph.GetActiveEdges(NormalizeKey(key), factsByKey))
                    if (owner.TryGetValue(NormalizeKey(edge.Destination), out var j) && j != i
                        && CanUnionAcrossDatabase(incidentStories[i], incidentStories[j]))
                        Union(i, j);

        var components = new Dictionary<int, List<AnalysisStory>>();
        for (var i = 0; i < incidentStories.Count; i++)
        {
            var root = Find(i);
            if (!components.TryGetValue(root, out var list))
                components[root] = list = new List<AnalysisStory>();
            list.Add(incidentStories[i]);
        }
        return components.Values.ToList();
    }

    /// <summary>
    /// Guards the incident union against merging two DB-scoped findings from DIFFERENT databases
    /// (correlate-and-focus DB-awareness — vetted option i). A server-scoped story (no DatabaseName)
    /// bridges freely, so a server-wide symptom (CPU, waits) still correlates with a db-scoped cause;
    /// only two stories that EACH name a database, and name DIFFERENT ones, are held apart. This is
    /// the structural fix that stops a db1 finding and a db2 finding from being fingerprinted into one
    /// cross-database incident (the anomaly-fold reconciler is DB-aware for the same reason). It does
    /// not over-fragment same-database incidents: same-DB and server-scoped pairs still union.
    /// </summary>
    private static bool CanUnionAcrossDatabase(AnalysisStory a, AnalysisStory b)
    {
        if (string.IsNullOrEmpty(a.DatabaseName) || string.IsNullOrEmpty(b.DatabaseName))
            return true;
        return string.Equals(a.DatabaseName, b.DatabaseName, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Maps a relabeled THREADPOOL story root (THREADPOOL_PARALLEL / _BLOCKING / _MIXED) back to the
    /// base THREADPOOL key the relationship graph and fact set use, so clustering sees its edges.
    /// Every other key passes through unchanged.
    /// </summary>
    private static string NormalizeKey(string key) =>
        key.StartsWith("THREADPOOL_", StringComparison.Ordinal) ? "THREADPOOL" : key;

    /// <summary>
    /// Stable hash for story path deduplication and muting.
    /// </summary>
    private static string ComputeHash(string storyPath)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(storyPath));
        return Convert.ToHexString(bytes).ToLowerInvariant()[..16];
    }
}
