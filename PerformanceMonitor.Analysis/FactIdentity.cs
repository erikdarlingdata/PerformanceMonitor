using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>A hop of a story's path whose fact names something, carried on the story for the root's card (#3691).</summary>
/// <param name="Key">The hop fact's key, as it appears in <see cref="AnalysisStory.Path"/>.</param>
/// <param name="Identity">The operator-facing name <see cref="FactIdentity.Describe"/> rendered.</param>
/// <param name="Severity">The hop fact's final severity, after amplifiers.</param>
public sealed record NamedHop(string Key, string Identity, double Severity);

/// <summary>
/// Which fact keys name a thing, and how the name is read off the fact (#3691): a hop under a root would otherwise hide its
/// holder from the root card. <see cref="InferenceEngine.BuildStories"/> records these hops on
/// <see cref="AnalysisStory.NamedHops"/> (not persisted) and <see cref="FactAdvice.PopulateStoryText"/> adds one sentence each.
/// <para>Membership is an explicit list per engine: having an ObjectName is not enough, since wait facts carry the event name
/// there and the config-change fact carries setting names. A rostered key with an empty seam is not named.
/// Severity, path and story hash are unchanged.</para>
/// </summary>
public static class FactIdentity
{
    /// <summary>
    /// How many named hops a root's advice carries, highest severity first. Three is the reading budget of one card.
    /// The story's <see cref="AnalysisStory.Path"/> still lists every hop.
    /// </summary>
    public const int MaxNamedHops = 3;

    /// <summary>The prefix every composed sentence starts with — one spelling, so a test can find the sentence
    /// and a reader can recognise the shape across engines.</summary>
    public const string SentenceMarker = "Behind it:";

    /// <summary>
    /// The SQL Server keys that name a thing, plus the dynamic <see cref="SqlServerBadActorPrefix"/> family: the lead-blocker
    /// session, the Agent job furthest past its history (#3693), the two object anomalies' table and the two query facts' top
    /// query or plan (#6640). No edge reaches the two anomaly keys.
    /// </summary>
    public static readonly IReadOnlyList<string> SqlServerKeys = new[]
    {
        "BLOCKING_CHAIN",
        "RUNNING_JOBS",
        "ANOMALY_OBJECT_GROWTH",
        "ANOMALY_OBJECT_CONTENTION",
        "QUERY_SPILLS",
        "PARAMETER_SENSITIVITY",
    };

    /// <summary>The SQL Server per-statement family, keyed <c>BAD_ACTOR_&lt;query_hash&gt;</c>; the hash IS the name.</summary>
    public const string SqlServerBadActorPrefix = "BAD_ACTOR_";

    /// <summary>
    /// The PostgreSQL-target keys that name a thing, each through a field its collector already fills
    /// (<see cref="Fact.ObjectName"/>, <see cref="Fact.DatabaseName"/>).
    /// <see cref="PgTargetFactKeys.BadActorKeyPrefix"/> is the dynamic family (<c>queryid</c> is the name).
    /// </summary>
    public static readonly IReadOnlyList<string> PostgresKeys = new[]
    {
        PgTargetFactKeys.IdleInTransaction,
        PgTargetFactKeys.BlockingChain,
        PgTargetFactKeys.LongRunningQuery,
        PgTargetFactKeys.LockWaitEvents,
        PgTargetFactKeys.AutovacuumBacklog,
        PgTargetFactKeys.XminHold,
        PgTargetFactKeys.BloatTrend,
        PgTargetFactKeys.IndexBloatTrend,
        PgTargetFactKeys.TableScans,
        PgTargetFactKeys.ReplicationLag,
        PgTargetFactKeys.SlotRetention,
        PgTargetFactKeys.SlotXmin,
        PgTargetFactKeys.SlotDecodingSpill,
        PgTargetFactKeys.SessionsDropped,
    };

    /// <summary>
    /// True when the key is on either engine's roster (exact or by the two per-statement prefixes). Does not say
    /// the fact HAS an identity — <see cref="Describe"/> answers that, because the seam may be empty.
    /// </summary>
    public static bool IsIdentityBearingKey(string? key)
    {
        if (string.IsNullOrEmpty(key))
            return false;
        if (SqlServerKeys.Contains(key, StringComparer.Ordinal) || PostgresKeys.Contains(key, StringComparer.Ordinal))
            return true;
        return key.StartsWith(SqlServerBadActorPrefix, StringComparison.Ordinal) && key.Length > SqlServerBadActorPrefix.Length
            || key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal) && key.Length > PgTargetFactKeys.BadActorKeyPrefix.Length;
    }

    /// <summary>
    /// The operator-facing identity of a fact, or null when the key is not rostered or its seam is empty. Names are
    /// back-quoted as the frozen advice quotes them. A database follows as "on `db`" for a session holder and "in `db`"
    /// for an object or statement.
    /// </summary>
    public static string? Describe(Fact? fact)
    {
        if (fact is null || string.IsNullOrEmpty(fact.Key))
            return null;
        var key = fact.Key;
        var subject = Subject(fact);

        if (key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
            return subject is null ? null : InDatabase($"statement {subject}", fact.DatabaseName);
        if (key.StartsWith(SqlServerBadActorPrefix, StringComparison.Ordinal))
            return subject is null ? null : InDatabase($"query hash `{subject}`", fact.DatabaseName);

        switch (key)
        {
            case "BLOCKING_CHAIN":
            {
                if (!fact.Metadata.TryGetValue("worst_apex_spid", out var spid) || spid <= 0)
                    return null;
                var sleeping = fact.Metadata.TryGetValue("worst_apex_sleeping", out var s) && s > 0;
                return $"lead-blocker session {((long)Math.Round(spid)).ToString(CultureInfo.InvariantCulture)}{(sleeping ? ", sleeping" : string.Empty)}";
            }
            case "RUNNING_JOBS":
                return subject is null ? null : $"Agent job `{subject}`";
            case "ANOMALY_OBJECT_GROWTH":
            case "ANOMALY_OBJECT_CONTENTION":
                return subject is null ? null : InDatabase($"table `{subject}`", fact.DatabaseName);
            case "QUERY_SPILLS":
                return subject is null ? null : $"most spilled query `{subject}`";
            case "PARAMETER_SENSITIVITY":
                return subject is null ? null : $"most sensitive plan `{subject}`";
        }

        if (key == PgTargetFactKeys.IdleInTransaction || key == PgTargetFactKeys.LongRunningQuery)
            return subject is null ? null : OnDatabase($"`{subject}`", fact.DatabaseName);
        if (key == PgTargetFactKeys.BlockingChain)
            return subject is null ? null : OnDatabase($"lead blocker `{subject}`", fact.DatabaseName);
        if (key == PgTargetFactKeys.LockWaitEvents)
            return subject is null ? null : $"relation `{subject}`";
        if (key == PgTargetFactKeys.AutovacuumBacklog || key == PgTargetFactKeys.BloatTrend || key == PgTargetFactKeys.TableScans)
            return subject is null ? null : InDatabase($"table `{subject}`", fact.DatabaseName);
        if (key == PgTargetFactKeys.IndexBloatTrend)
            return subject is null ? null : InDatabase($"index `{subject}`", fact.DatabaseName);
        if (key == PgTargetFactKeys.XminHold)
            return subject is null ? null : $"horizon holder `{subject}`";
        if (key == PgTargetFactKeys.ReplicationLag)
            return subject is null ? null : $"standby `{subject}`";
        if (key == PgTargetFactKeys.SlotRetention || key == PgTargetFactKeys.SlotXmin || key == PgTargetFactKeys.SlotDecodingSpill)
            return subject is null ? null : InDatabase($"slot `{subject}`", fact.DatabaseName);

        return null;
    }

    /// <summary>
    /// The raw name the identity is built from: <see cref="Fact.ObjectName"/>, or the key suffix for the two
    /// per-statement families. Null for a numeric seam (<c>BLOCKING_CHAIN</c> reads its spid in <see cref="Describe"/>).
    /// </summary>
    private static string? Subject(Fact fact)
    {
        if (!string.IsNullOrWhiteSpace(fact.ObjectName))
            return fact.ObjectName.Trim();
        var key = fact.Key ?? string.Empty;
        if (key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal) && key.Length > PgTargetFactKeys.BadActorKeyPrefix.Length)
            return key.Substring(PgTargetFactKeys.BadActorKeyPrefix.Length);
        if (key.StartsWith(SqlServerBadActorPrefix, StringComparison.Ordinal) && key.Length > SqlServerBadActorPrefix.Length)
            return key.Substring(SqlServerBadActorPrefix.Length);
        return null;
    }

    /// <summary>
    /// The identity-bearing hops of a traversal path: every node after the root whose fact <see cref="Describe"/>s to a
    /// name, highest severity first (ties keep path order), capped at <see cref="MaxNamedHops"/>. The root's own advice
    /// names it.
    /// </summary>
    public static List<NamedHop> NamedHopsOf(IReadOnlyList<string> path, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        if (path is null || path.Count < 2 || factsByKey is null)
            return [];
        var hops = new List<NamedHop>();
        for (var i = 1; i < path.Count; i++)
        {
            if (!factsByKey.TryGetValue(path[i], out var fact))
                continue;
            var identity = Describe(fact);
            if (identity is null)
                continue;
            hops.Add(new NamedHop(path[i], identity, fact.Severity));
        }
        return hops
            .OrderByDescending(h => h.Severity)
            .Take(MaxNamedHops)
            .ToList();
    }

    /// <summary>
    /// The sentence a root's investigation gains per named hop, with a leading space: the identity as label, then
    /// <paramref name="headline"/> (identity alone when there is none). A repeated name is not deduped, because that would drop
    /// the database or the identity.
    /// </summary>
    public static string Sentence(NamedHop hop, string? headline)
    {
        if (hop is null)
            return string.Empty;
        var severity = hop.Severity.ToString("0.00", CultureInfo.InvariantCulture);
        var trimmedHeadline = string.IsNullOrWhiteSpace(headline) ? null : headline.Trim();
        var body = trimmedHeadline is null ? hop.Identity : $"{hop.Identity}: {trimmedHeadline}";
        return $" {SentenceMarker} `{hop.Key}` (severity {severity}): {body}{(EndsWithTerminator(body) ? string.Empty : ".")}";
    }

    private static bool EndsWithTerminator(string text) =>
        text.Length > 0 && (text[^1] == '.' || text[^1] == '!' || text[^1] == '?');

    private static string InDatabase(string identity, string? databaseName) =>
        string.IsNullOrWhiteSpace(databaseName) ? identity : $"{identity} in `{databaseName}`";

    private static string OnDatabase(string identity, string? databaseName) =>
        string.IsNullOrWhiteSpace(databaseName) ? identity : $"{identity} on `{databaseName}`";
}
