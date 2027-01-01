using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One object a summary fact ranks, in that fact's units (#3691). Entry <c>[0]</c> is the fact's own subject
/// (<see cref="Fact.ObjectName"/>, <see cref="Fact.Value"/>), except <c>QUERY_SPILLS</c> (#6640): its value is the total spilled
/// pages and entry <c>[0]</c> holds the worst query's own. The order is the collector's rank, never re-sorted.
/// <para><see cref="Figures"/> keys are the family's un-prefixed metadata names. Null when <see cref="Value"/> is enough.</para>
/// </summary>
public sealed record RankedObject(
    string ObjectName,
    string? DatabaseName,
    double Value,
    IReadOnlyDictionary<string, double>? Figures = null,
    PgRelationName? Relation = null);

/// <summary>
/// The parts of a PostgreSQL relation's name as the store holds them, for a command. <c>ObjectName</c> is the joined text for prose,
/// and a dot in a name makes it ambiguous (#13475). <paramref name="Columns"/> is a column list already quoted for a command.
/// </summary>
public sealed record PgRelationName(string? Schema, string Name, string? Columns = null)
{
    /// <summary>The parts of a stored row, null when it names no relation.</summary>
    public static PgRelationName? From(string? schema, string? name) => string.IsNullOrEmpty(name) ? null : new PgRelationName(schema, name);
}

/// <summary>
/// The cap on <see cref="Fact.Ranked"/>: a card is a summary, so more rows need a drill-down or a tool (#3761).
/// <para><c>partial</c>: the payload half is in <c>FactRankedPayload.cs</c>.</para>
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

    /// <summary>The parts of <see cref="ObjectName"/> when it names a PostgreSQL relation. Not persisted and in no payload.</summary>
    public PgRelationName? Relation { get; set; }

    /// <summary>The table that owns the TOAST table <see cref="ObjectName"/> names, when the read found it. Not persisted and in no payload.</summary>
    public PgRelationName? ToastOwner { get; set; }

    /// <summary>
    /// The objects this fact ranks, worst first, entry [0] being the fact's own subject (see <see cref="RankedObject"/>).
    /// Payloads emit <c>ranked</c> only at two or more entries (#6640). Not persisted: <c>get_analysis_facts</c> recomputes it.
    /// </summary>
    public List<RankedObject> Ranked { get; set; } = [];

    /// <summary>
    /// The exact <c>queryid</c> of the statement this fact names, for a fact whose key and <see cref="ObjectName"/> are taken.
    /// A <c>long</c> because <see cref="Metadata"/> is doubles, which round a 64-bit id. <c>get_analysis_facts</c> emits it
    /// as <c>query_id</c> text.
    /// </summary>
    public long? QueryId { get; set; }

    /// <summary>The database of the query PLAN_REGRESSION's <c>largest_factor_query_id</c> names (#13742): a Query Store id is unique only within
    /// its database. Not persisted and in no payload, the advice text carries it.</summary>
    public string? LargestFactorDatabase { get; set; }

    /// <summary>Why the forced plan of PLAN_REGRESSION's lead query last failed to apply (#14460), as Query Store names it (NO_INDEX). Null when the
    /// force does not fail. Not persisted and in no payload, the advice text carries it.</summary>
    public string? ForceFailureReason { get; set; }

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
    /// Amplifier checks matched on the root fact (#3538), folded into <see cref="Confidence"/> by
    /// <see cref="StoryConfidence.Compute(int, int, int)"/>. Separate because notifications route on the components (#3712).
    /// Zero for a root with no catalogue and for the by-construction 1.0 stories. Ephemeral.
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
    /// Hops after the root whose fact names a thing, highest severity first, at most <see cref="FactIdentity.MaxNamedHops"/> (#3691).
    /// <c>FactAdvice.PopulateStoryText</c> adds a sentence per entry to the root's advice. Ephemeral, the sentence persists in StoryText.
    /// </summary>
    public List<NamedHop> NamedHops { get; set; } = [];

    /// <summary>
    /// Config-advisory facts on an active edge the greedy walk did not follow (#3691). The engine marks them consumed so they do not
    /// root their own card.
    ///
    /// <para>Never part of the path: <see cref="Path"/>, <see cref="StoryPath"/>, <see cref="StoryPathHash"/>, <see cref="LeafFactKey"/>
    /// and <see cref="FactCount"/> ignore them, so the hash that mutes, counts and fingerprints key on does not move. They lift neither
    /// <see cref="Severity"/> nor <see cref="Confidence"/>. Highest severity first, ties by ordinal key. Ephemeral, but the appended
    /// advice persists (#4730).</para>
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
    /// The fact keys on this finding's chain, root first (#3859). Use this, not a split of <see cref="StoryPath"/> on <c>" → "</c>,
    /// which a key containing the arrow would corrupt. Ephemeral like <see cref="SideLeafKeys"/>. See <see cref="StoryKeys"/>.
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
