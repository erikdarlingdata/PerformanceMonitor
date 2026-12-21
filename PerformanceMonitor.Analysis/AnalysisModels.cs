using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One object a summary fact ranks, in that fact's own units (#3691). A card names its top few, so the list is capped at
/// <see cref="FactRanked.MaxObjects"/>.
///
/// <para>Entry <c>[0]</c> is the fact's own subject (<see cref="Fact.ObjectName"/> and <see cref="Fact.Value"/>), so a card
/// has one truth about its worst object. Exception (#6640): <c>QUERY_SPILLS</c> scores on the window's total spilled pages, so
/// its <see cref="Fact.Value"/> is that total and entry <c>[0]</c>'s value is the worst query's own pages. The order is the
/// collector's rank, never re-sorted here. <c>FactRankedTests</c> pins this.</para>
///
/// <para><see cref="Figures"/> is a dictionary because each family ranks on its own quantity and a shared record cannot name
/// them all. Doubles, like <see cref="Fact.Metadata"/>. Null when the rank needs no figures beyond <see cref="Value"/>. Keys
/// are the family's un-prefixed metadata names.</para>
/// </summary>
public sealed record RankedObject(
    string ObjectName,
    string? DatabaseName,
    double Value,
    IReadOnlyDictionary<string, double>? Figures = null);

/// <summary>
/// The cap on <see cref="Fact.Ranked"/>: a card is a summary, so a collector that wants more rows needs a drill-down or a tool
/// (<c>get_pg_autovacuum_health</c>, <c>get_pg_index_usage</c>). Three is the number #3761 chose. Ruled by the maintainer, 2026-09-22.
///
/// <para><c>partial</c> because the payload half lives in <c>FactRankedPayload.cs</c>, which knows about <c>JsonObject</c> and
/// the tools' serializer options.</para>
/// </summary>
public static partial class FactRanked
{
    /// <summary>How many objects a fact may rank, entry [0] (the fact's own subject) included.</summary>
    public const int MaxObjects = 3;

    /// <summary>
    /// #6640: the name a query fact ranks a query by, <c>database/query_hash</c> or <c>database/query_hash/query_plan_hash</c>.
    /// Both SKUs build it here. A NULL part reads as a placeholder because the string is printed into card prose, where an empty
    /// part shows as <c>Sales/</c> or <c>/</c>. Display only: the aggregate's identity (the COALESCE in its SQL) is untouched.
    /// </summary>
    public static string QueryName(string? database, string? queryHash, string? queryPlanHash = null)
    {
        var name = (string.IsNullOrEmpty(database) ? "(no database)" : database) + "/" + (string.IsNullOrEmpty(queryHash) ? "(no hash)" : queryHash);
        return queryPlanHash is null ? name : name + "/" + (queryPlanHash.Length == 0 ? "(no plan hash)" : queryPlanHash);
    }
}

/// <summary>
/// A scored observation from collected data.
/// </summary>
public class Fact
{
    public string Source { get; set; } = string.Empty;
    public string Key { get; set; } = string.Empty;
    public double Value { get; set; }
    public double BaseSeverity { get; set; }
    public double Severity { get; set; }
    public int ServerId { get; set; }
    public string? DatabaseName { get; set; }

    /// <summary>
    /// Optional object name (schema.table, optionally with an index) for object-scoped facts such as ANOMALY_OBJECT_*, which the
    /// doubles-only <see cref="Metadata"/> cannot carry. When a fact ranks several objects this is the first entry of <see cref="Ranked"/>.
    /// </summary>
    public string? ObjectName { get; set; }

    /// <summary>
    /// The objects this fact ranks, worst first, entry [0] being the fact's own subject (<see cref="ObjectName"/> /
    /// <see cref="Value"/>), see <see cref="RankedObject"/>. Empty for most facts, and the payloads emit <c>ranked</c> only at
    /// two or more entries (#6640).
    ///
    /// <para>Ephemeral: only <see cref="AnalysisFinding"/> is persisted, and <c>get_analysis_facts</c> re-runs collect and score,
    /// so this needs no store column.</para>
    /// </summary>
    public List<RankedObject> Ranked { get; set; } = [];

    /// <summary>
    /// Raw metric values for analysis and audit trail.
    /// Keys are metric-specific (e.g., "wait_time_ms", "waiting_tasks_count").
    /// </summary>
    public Dictionary<string, double> Metadata { get; set; } = [];

    /// <summary>
    /// Amplifiers that were evaluated for this fact.
    /// </summary>
    public List<AmplifierResult> AmplifierResults { get; set; } = [];
}

/// <summary>
/// Result of evaluating a single amplifier against the fact set.
/// </summary>
public class AmplifierResult
{
    public string Description { get; set; } = string.Empty;
    public bool Matched { get; set; }
    public double Boost { get; set; }
}

/// <summary>
/// A conditional edge in the relationship graph.
/// </summary>
public class Edge
{
    public string Source { get; set; } = string.Empty;
    public string Destination { get; set; } = string.Empty;
    public string Category { get; set; } = string.Empty;
    public string PredicateDescription { get; set; } = string.Empty;

    /// <summary>
    /// Evaluates whether this edge should be followed given the current fact set.
    /// </summary>
    public Func<IReadOnlyDictionary<string, Fact>, bool> Predicate { get; set; } = _ => false;
}

/// <summary>
/// A complete analysis story — the path from root symptom to leaf recommendation.
/// </summary>
public class AnalysisStory
{
    public string RootFactKey { get; set; } = string.Empty;
    /// <summary>The root fact's RAW collected value (the setting/metric — MAXDOP 0, a wait's
    /// fraction-of-period, CPU%, etc.), NOT its severity. <see cref="Severity"/> is the separate
    /// 0–~2 score. Surfaced as MCP root_fact.value and in the notification headline.</summary>
    public double RootFactValue { get; set; }
    public double Severity { get; set; }
    public double Confidence { get; set; }
    public string Category { get; set; } = string.Empty;
    public List<string> Path { get; set; } = [];
    public string StoryPath { get; set; } = string.Empty;
    public string StoryPathHash { get; set; } = string.Empty;
    public string StoryText { get; set; } = string.Empty;
    public string? LeafFactKey { get; set; }
    /// <summary>The leaf fact's RAW collected value (see <see cref="RootFactValue"/>), not severity.</summary>
    public double? LeafFactValue { get; set; }
    public int FactCount { get; set; }
    public bool IsAbsolution { get; set; }

    /// <summary>
    /// How many of the root fact's amplifier checks matched, the corroboration count
    /// <see cref="StoryConfidence.Compute(int, int, int)"/> folds into <see cref="Confidence"/> (#3538 A6). Kept separate because
    /// the notification layer routes on the corroboration components, not the confidence scalar (#3712). Zero for a root with no
    /// catalogue and for the by-construction 1.0 stories (absolution, same-statement pileup), which <c>FindingRouting</c> names by
    /// root key. Ephemeral.
    /// </summary>
    public int MatchedAmplifiers { get; set; }

    /// <summary>
    /// How many amplifier checks the scorer defined for the root fact, the denominator of the amplifier share. Zero means no
    /// catalogue, which is absence of evidence rather than evidence against. Ephemeral, like <see cref="MatchedAmplifiers"/>.
    /// </summary>
    public int DefinedAmplifiers { get; set; }

    /// <summary>
    /// Stable id for the incident this story belongs to: a fingerprint of the run's primary (highest-severity) finding and
    /// database, shared by every finding of one run so a recurring incident keeps one id. Set by
    /// <see cref="IncidentId.StampStories"/> and persisted. Empty for a healthy or absolution-only run.
    /// </summary>
    public string IncidentId { get; set; } = string.Empty;

    /// <summary>
    /// Metadata from the root fact (raw metric values used to assemble the story).
    /// Ephemeral — copied onto the finding for the notification layer, not persisted.
    /// </summary>
    public Dictionary<string, double>? RootFactMetadata { get; set; }

    /// <summary>
    /// The window figures a paging floor reads for a chain through PLAN_REGRESSION (#7084): the server's average CPU and how many
    /// queries' timeouts rose. Read off the pass's facts in <see cref="FindingPageFloor.Evidence"/>, because a CPU fact that
    /// scored 0 is not on the story. Null for every other story. Ephemeral.
    /// </summary>
    public Dictionary<string, double>? PageEvidence { get; set; }

    /// <summary>
    /// The root fact's <see cref="Fact.Ranked"/> list, so <c>analyze_server</c>'s <c>root_fact</c> can name the objects the card's
    /// prose names (#3691). Ephemeral: a finding read back from <c>analysis_findings</c> carries none, and the persisted names are
    /// in <see cref="StoryText"/>. Empty for nearly every story, which the payload's two-or-more rule rests on
    /// (<see cref="FactRanked.Attach"/>).
    /// </summary>
    public List<RankedObject> RootFactRanked { get; set; } = [];

    /// <summary>
    /// Database the root fact pertains to, if any (e.g. BAD_ACTOR_* facts). Copied onto the
    /// finding so recommendation cards can show a database. Null for server-scope stories.
    /// </summary>
    public string? DatabaseName { get; set; }

    /// <summary>
    /// The hops after the root whose fact names a thing (the parked application, lead blocker, job, table), highest severity first,
    /// at most <see cref="FactIdentity.MaxNamedHops"/>, as <see cref="InferenceEngine.BuildStories"/> recorded them (#3691).
    /// FactAdvice's PopulateStoryText composes one sentence per entry onto the root's advice, which is how the name reaches every
    /// card, e-mail and MCP payload. Ephemeral, the sentence in StoryText persists. Empty for a one-node story, an absolution, or a
    /// chain where no hop names anything.
    /// </summary>
    public List<NamedHop> NamedHops { get; set; } = [];

    /// <summary>
    /// Config-advisory facts that hang off a node on this story's path by an active edge the greedy walk did not follow, the lever
    /// beside the incident (#3691). The walk takes one edge per node, so the skipped leaf would otherwise root its own card beside
    /// the incident it belongs to. The engine sweeps them onto the story and marks them consumed.
    ///
    /// <para>They ride beside the path, never in it: <see cref="Path"/>, <see cref="StoryPath"/>, <see cref="StoryPathHash"/>,
    /// <see cref="LeafFactKey"/> and <see cref="FactCount"/> ignore them, so the incident identity (the hash every mute,
    /// occurrence count and fingerprint keys on) does not move. A side leaf does not lift <see cref="Severity"/> or
    /// <see cref="Confidence"/>, since it is context, not corroboration. Highest severity first, ties by ordinal key. Ephemeral:
    /// the payload's <c>side_leaves</c> array is what <c>analyze_server</c> renders, and the headline and remediation
    /// <c>FactAdvice.PopulateStoryText</c> appends to the root's advice persist (#4730).</para>
    /// </summary>
    public List<string> SideLeafKeys { get; set; } = [];
}

/// <summary>
/// One distinct story path a server has stored under one root fact key across the findings retention (#8012): the rendered
/// path, its hash (the page row's identity), the category, and the fact count, which says whether the path is a plain join of
/// fact keys (the pileup's path carries a statement hash beside its one fact). The analysis page hold reads it to find a wider
/// path of a story whose path got shorter. Nothing else on the row is read.
/// </summary>
public sealed record StoredStoryPath(string StoryPathHash, string StoryPath, string Category, int FactCount);

/// <summary>
/// A persisted finding from a previous analysis run.
/// Maps to the analysis_findings table.
/// </summary>
public class AnalysisFinding
{
    public long FindingId { get; set; }
    public DateTime AnalysisTime { get; set; }
    public int ServerId { get; set; }
    public string ServerName { get; set; } = string.Empty;
    public string? DatabaseName { get; set; }
    public DateTime? TimeRangeStart { get; set; }
    public DateTime? TimeRangeEnd { get; set; }
    public double Severity { get; set; }
    public double Confidence { get; set; }
    public string Category { get; set; } = string.Empty;
    public string StoryPath { get; set; } = string.Empty;
    public string StoryPathHash { get; set; } = string.Empty;
    /// <summary>Stable id for the incident this finding belongs to — see
    /// <see cref="AnalysisStory.IncidentId"/>. Persisted to analysis_findings.incident_id.</summary>
    public string IncidentId { get; set; } = string.Empty;
    public string StoryText { get; set; } = string.Empty;
    public string RootFactKey { get; set; } = string.Empty;
    /// <summary>The root fact's RAW collected value (the setting/metric), NOT its severity — see
    /// <see cref="AnalysisStory.RootFactValue"/>. Persisted to analysis_findings.root_fact_value.</summary>
    public double? RootFactValue { get; set; }
    public string? LeafFactKey { get; set; }
    /// <summary>The leaf fact's RAW collected value (see <see cref="RootFactValue"/>), not severity.</summary>
    public double? LeafFactValue { get; set; }
    public int FactCount { get; set; }

    /// <summary>
    /// The root fact's matched amplifier count, from <see cref="AnalysisStory.MatchedAmplifiers"/> (#3712). Populated on the write
    /// path for the notification layer's routing gate and not persisted. A read-back finding carries 0, and a read-side surface
    /// re-derives the route through <c>FindingRouting.ClassifyPersisted</c>.
    /// </summary>
    public int MatchedAmplifiers { get; set; }

    /// <summary>The root fact's defined amplifier count, carried in from
    /// <see cref="AnalysisStory.DefinedAmplifiers"/> (#3712). Ephemeral, not persisted.</summary>
    public int DefinedAmplifiers { get; set; }

    /// <summary>
    /// The config levers hanging off this finding's chain, from <see cref="AnalysisStory.SideLeafKeys"/> (#3691). Ephemeral: no
    /// <c>analysis_findings</c> column, so a read-back finding carries none, and the headline and remediation
    /// <c>FactAdvice.PopulateStoryText</c> appended to <see cref="StoryText"/> persist. The <c>side_leaves</c> array in
    /// <c>analyze_server</c> renders from this.
    /// </summary>
    public List<string> SideLeafKeys { get; set; } = [];

    /// <summary>
    /// The fact keys on this finding's chain, root first, from <see cref="AnalysisStory.Path"/> (#3859). Ephemeral like
    /// <see cref="SideLeafKeys"/>: no <c>analysis_findings</c> column, so the read-back chain stays the rendered
    /// <see cref="StoryPath"/> string.
    ///
    /// <para>Consumers take this typed list instead of splitting the rendered path on <c>" → "</c>, so a fact key containing the
    /// arrow or a change to the join string in <c>InferenceEngine.BuildStory</c> / <c>SameStatementPileupDetector</c> cannot
    /// corrupt them. See <see cref="StoryKeys"/>, which pairs it with the levers.</para>
    /// </summary>
    public List<string> PathKeys { get; set; } = [];

    /// <summary>
    /// Drill-down data collected after graph traversal. Ephemeral — not persisted.
    /// Contains supporting detail keyed by category (e.g., "top_deadlocks", "queries_at_spike").
    /// </summary>
    public Dictionary<string, object>? DrillDown { get; set; }

    /// <summary>
    /// The built remediation action for this finding. AnalysisService builds it post-enrich on the write path via FactRemediation,
    /// serializes it into <c>remediation_action_json</c>, and deserializes it here on read. It takes no part in scoring or
    /// traversal. It is persisted because the builders need a drill-down that GetRecentFindingsAsync does not return, and the
    /// Recommendations surface must drive Apply and the two-sided consent gate from a stored finding. Null when no execution shape applies.
    /// </summary>
    public RemediationAction? Remediation { get; set; }

    /// <summary>
    /// Metadata from the root fact, carried in from <see cref="AnalysisStory.RootFactMetadata"/> for the notification layer.
    /// Not persisted. In practice anomaly-detector baseline context: mean, stddev, tier, hour, dow.
    /// </summary>
    public Dictionary<string, double>? RootFactMetadata { get; set; }

    /// <summary>The window figures a paging floor reads, carried in from <see cref="AnalysisStory.PageEvidence"/> (#7084).
    /// Ephemeral, not persisted: a finding read back from the store carries none and is never held by a floor.</summary>
    public Dictionary<string, double>? PageEvidence { get; set; }

    /// <summary>
    /// The root fact's ranked objects, from <see cref="AnalysisStory.RootFactRanked"/> (#3691), so <c>analyze_server</c>'s
    /// <c>root_fact</c> carries the <c>ranked</c> array beside the advice that names them. Ephemeral: a read-back finding carries
    /// none and its card states the names through <see cref="StoryText"/> alone.
    /// </summary>
    public List<RankedObject> RootFactRanked { get; set; } = [];
}

/// <summary>
/// A muted finding pattern. Maps to the analysis_muted table.
/// </summary>
public class AnalysisMuted
{
    public long MuteId { get; set; }
    public int? ServerId { get; set; }
    public string? DatabaseName { get; set; }
    public string StoryPathHash { get; set; } = string.Empty;
    public string StoryPath { get; set; } = string.Empty;
    public DateTime MutedDate { get; set; }
    public string? Reason { get; set; }
}
