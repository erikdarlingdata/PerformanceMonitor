/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One finding the store holds for a listed ceilings query consumer (#10533): its source, the database and Query Store query id
/// it names (null where the source has none), its newest sighting in the window, and the hours_back a tool ending at the window's end
/// reads it with: the whole hours back to that sighting and one more. <paramref name="Index"/> is the request a missing_index link
/// shows (#11159), null for every other source.</summary>
public sealed record CeilingConsumerLink(string Source, string DatabaseName, long? QueryId, DateTime SeenUtc, int HoursBack, CeilingMissingIndex? Index = null);

/// <summary>The costliest missing-index request of a consumer's newest stored plan in one database (#11159), by the parser's impact, with the
/// table and column lists as analyze_query_plan's missing_indexes[] names them, and <paramref name="Requests"/> the distinct requests that
/// plan holds.</summary>
public sealed record CeilingMissingIndex(
    string Table, IReadOnlyList<string> EqualityColumns, IReadOnlyList<string> InequalityColumns, IReadOnlyList<string> IncludeColumns, int Requests);

/// <summary>Why the missing_index read left hashes not searched (#11385): <see cref="Bound"/> is the read's own time (the 5 s bound, no time
/// left for the older-plan statement, or the section's deadline ending after the first statement), <see cref="Failed"/> is any other
/// failure of the older-plan statement. When both happen, <see cref="Failed"/> is the one reported.</summary>
public enum OlderPlanEnd
{
    None = 0,
    Bound = 1,
    Failed = 2,
}

/// <summary>The missing_index links of the listed query hashes (#11159), keyed by hash, and the listed hashes with no stored plan in
/// the window, so an absent link is not read as a plan that asks for nothing. <paramref name="NotSearchedHashes"/> are the listed hashes with at
/// least one pair the read did not finish (#11191, #11385): the older-plan statement failed or ran past the bound, or the parse stopped
/// at the bound. Such a hash can still show a link from a sibling database. They are not in <paramref name="WithoutPlanHashes"/>.
/// <paramref name="NotSearchedEnd"/> says why, and <paramref name="OlderPlanFailure"/> is the failed older-plan statement's exception,
/// for the caller to log. <paramref name="PlanTooLargeHashes"/> are the listed hashes with a pair whose newest plan is over the capture cap and
/// whose newest hour holds no stored plan (#14205), as its older plans are not looked for. Such a hash can still show a sibling database's link,
/// and it can be in <paramref name="NotSearchedHashes"/> for another database. It is not in <paramref name="WithoutPlanHashes"/>.</summary>
public sealed record CeilingsMissingIndexRead(
    IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>> Links, IReadOnlySet<string> WithoutPlanHashes, IReadOnlySet<string> NotSearchedHashes,
    OlderPlanEnd NotSearchedEnd, Exception? OlderPlanFailure, IReadOnlySet<string> PlanTooLargeHashes)
{
    public int WithoutPlan => WithoutPlanHashes.Count;

    public int NotSearched => NotSearchedHashes.Count;

    public int PlanTooLarge => PlanTooLargeHashes.Count;
}

public static partial class DarlingHeadroomReader
{
    /// <summary>The consumer's newest stored plan in the window holds a missing-index request (#11159).</summary>
    public const string MissingIndexLinkSource = "missing_index";

    /// <summary>A Query Store force of a plan of the consumer's statement (collect.query_store_forced_plans).</summary>
    public const string ForcedPlanLinkSource = "forced_plan";

    /// <summary>An automatic tuning recommendation for the consumer's statement (collect.plan_correction).</summary>
    public const string PlanCorrectionLinkSource = "plan_correction";

    /// <summary>The consumer spilled to tempdb, by the rule QUERY_SPILLS counts a spilling query by: a row that ran
    /// (delta_execution_count above 0) and spilled (delta_spills above 0).</summary>
    public const string SpillLinkSource = "spill";

    /// <summary>
    /// #10536: the change class <c>record_perfcast_applied_change</c> takes for acting on a link of <paramref name="source"/>. A forced
    /// plan and an automatic tuning recommendation are plan forces, a spill's fix is a query change, a missing index request's is an
    /// index (#11159). Any other source has no class and never ranks a consumer.
    /// </summary>
    public static string? ChangeClassOfLinkSource(string source) => source switch
    {
        ForcedPlanLinkSource => AppliedChangeRules.ClassPlanForce,
        PlanCorrectionLinkSource => AppliedChangeRules.ClassPlanForce,
        SpillLinkSource => AppliedChangeRules.ClassQueryChange,
        MissingIndexLinkSource => AppliedChangeRules.ClassIndex,
        _ => null,
    };

    /// <summary>
    /// The findings of the query hashes in $2 inside [$3, $4). Forced plans and tuning recommendations are keyed by
    /// (database, query_id) and reach a hash through <c>collect.query_store_text</c> (same CONVERT form as query_stats).
    /// spills read <c>collect.query_stats</c>. One row per source, database and query id (spills per database), newest
    /// first. A plan correction row without a recommendation name is a database state row and links nothing, as does a row
    /// without a database, or one captured before the stored statement was first compiled.
    /// </summary>
    internal static readonly string CeilingsLinksSql = $@"
SELECT t.query_hash, 'forced_plan' AS source, f.database_name, f.query_id, max(f.collection_time) AS seen
FROM collect.query_store_forced_plans AS f
JOIN collect.query_store_text AS t
  ON  t.server_id = f.server_id
  AND t.database_name = f.database_name
  AND t.query_id = f.query_id
  AND {QueryStoreTextStore.OfThisStatement("t", "f.collection_time")}
WHERE f.server_id = $1
AND   f.collection_time >= $3
AND   f.collection_time < $4
AND   t.query_hash = ANY($2::text[])
GROUP BY t.query_hash, f.database_name, f.query_id
UNION ALL
SELECT t.query_hash, 'plan_correction', p.database_name, p.query_id, max(p.collection_time)
FROM collect.plan_correction AS p
JOIN collect.query_store_text AS t
  ON  t.server_id = p.server_id
  AND t.database_name = p.database_name
  AND t.query_id = p.query_id
  AND {QueryStoreTextStore.OfThisStatement("t", "p.collection_time")}
WHERE p.server_id = $1
AND   p.collection_time >= $3
AND   p.collection_time < $4
AND   p.recommendation_name IS NOT NULL
AND   t.query_hash = ANY($2::text[])
GROUP BY t.query_hash, p.database_name, p.query_id
UNION ALL
SELECT s.query_hash, 'spill', s.database_name, NULL::bigint, max(s.collection_time)
FROM collect.query_stats AS s
WHERE s.server_id = $1
AND   s.collection_time >= $3
AND   s.collection_time < $4
AND   s.query_hash = ANY($2::text[])
AND   s.database_name IS NOT NULL
AND   s.delta_execution_count > 0
AND   s.delta_spills > 0
GROUP BY s.query_hash, s.database_name
ORDER BY 1, 5 DESC, 2, 3, 4";

    /// <summary>
    /// Reads the findings the store holds for <paramref name="queryHashes"/> on one server inside [<paramref name="start"/>,
    /// <paramref name="end"/>) in one statement. A hash with none maps to an empty list.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>>> ReadCeilingsLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var links = hashes.ToDictionary(h => h, _ => new List<CeilingConsumerLink>(), StringComparer.Ordinal);
        if (hashes.Length > 0)
        {
            await using var command = postgres.CreateCommand(CeilingsLinksSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!links.TryGetValue(reader.GetString(0), out var list))
                {
                    continue;
                }

                var seen = DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc);
                /* Whole hours past the gap and one more, so a window that leaves its start out still holds the sighting. */
                var hoursBack = (int)Math.Floor((DateTime.SpecifyKind(end, DateTimeKind.Utc) - seen).TotalHours) + 1;
                list.Add(new CeilingConsumerLink(
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    seen,
                    hoursBack));
            }
        }

        return links.ToDictionary(p => p.Key, p => (IReadOnlyList<CeilingConsumerLink>)p.Value, StringComparer.Ordinal);
    }

    /// <summary>
    /// #11159: the newest stored plan per query hash in $2 and database inside [$3, $4). A plan is in the row or in
    /// <c>collect.query_plan_dim</c> by digest, as text or gzip (#2069), so both are projected and C# resolves them
    /// (<see cref="PayloadDimensions.ResolveContent"/>). The newest row whose content resolves decides, and a pruned digest
    /// gives way to the next-older row, as analyze_query_plan does. Only each (hash, database, digest, own-text) group's
    /// newest row is probed. Used when rollup coverage gives no hourly plan, else
    /// <see cref="CeilingsNewestPlansRoutedSql"/> and <see cref="CeilingsOlderPlansSql"/> (#11191).
    /// <para>Column six is true for a pair with no plan in its newest hour whose newest row is over the capture cap
    /// (<see cref="PlanOverCap"/>, #14205). It comes back with no plan, as an older one is not the plan it runs with.</para>
    /// </summary>
    internal static readonly string CeilingsNewestPlansSql = $@"
WITH g AS MATERIALIZED
(
    SELECT DISTINCT ON (s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL)
        s.query_hash, s.database_name, s.collection_time, s.query_plan_xml, s.query_plan_digest, s.query_plan_xml_bytes
    FROM collect.query_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time >= $3
    AND   s.collection_time < $4
    AND   s.query_hash = ANY($2::text[])
    AND   s.database_name IS NOT NULL
    ORDER BY s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL, s.collection_time DESC, s.query_plan_xml_bytes DESC NULLS LAST
),
newest_row AS
(
    SELECT DISTINCT ON (g.query_hash, g.database_name)
        g.query_hash, g.database_name, date_trunc('hour', g.collection_time) AS newest, {PlanOverCap("g.")} AS over_cap
    FROM g
    ORDER BY g.query_hash, g.database_name, g.collection_time DESC, g.query_plan_xml_bytes DESC NULLS LAST
),
stored AS
(
    SELECT DISTINCT ON (c.query_hash, c.database_name)
        c.query_hash, c.database_name, c.collection_time, c.query_plan_xml, c.query_plan_digest
    FROM g AS c
    WHERE c.query_plan_xml IS NOT NULL
    OR    {PlanContentExists("c.query_plan_digest")}
    ORDER BY c.query_hash, c.database_name, c.collection_time DESC
),
n AS
(
    SELECT t.query_hash, t.database_name, p.collection_time, p.query_plan_xml, p.query_plan_digest, p.collection_time IS NULL AS too_large
    FROM newest_row AS t
    LEFT JOIN stored AS p
      ON  p.query_hash = t.query_hash
      AND p.database_name = t.database_name
      AND (p.collection_time >= t.newest OR NOT t.over_cap)
    WHERE p.collection_time IS NOT NULL
    OR    t.over_cap
)
SELECT n.query_hash, n.database_name, n.collection_time,
       COALESCE(n.query_plan_xml, d.query_plan_xml) AS query_plan_xml, d.query_plan_gz, n.too_large
FROM n{PayloadDimensions.RoutedPlanContentLateral("ns", "CASE WHEN n.query_plan_xml IS NULL THEN n.query_plan_digest END", "d")}
ORDER BY n.query_hash, n.collection_time DESC, n.database_name";

    /* A row whose plan was over the capture cap (#14205): it holds the size and no plan. False where no size was measured. */
    private static string PlanOverCap(string row) =>
        $"({row}query_plan_xml IS NULL AND {row}query_plan_digest IS NULL AND COALESCE({row}query_plan_xml_bytes > {QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes}, false))";

    /* A row's plan resolves: its own text, or a dimension row of its digest that holds text or gz. */
    private static readonly string NewestPlanResolves = $@"(s.query_plan_xml IS NOT NULL
           OR {PlanContentExists("s.query_plan_digest")})";

    /// <summary>
    /// A plan's content exists where its stamp routes it (#11516): an EXISTS over <see cref="PayloadDimensions.RoutedPlanContentLateral"/>
    /// for the digest <paramref name="digestExpr"/> that holds text or gz, so a dimension row holding neither does not count.
    /// </summary>
    private static string PlanContentExists(string digestExpr) =>
        "EXISTS (SELECT 1 FROM (SELECT 1 AS one) AS o"
        + PayloadDimensions.RoutedPlanContentLateral("pes", digestExpr, "pec")
        + "\n WHERE (pec.query_plan_xml IS NOT NULL OR pec.query_plan_gz IS NOT NULL))";

    /// <summary>
    /// #11191: the first statement answering <see cref="CeilingsNewestPlansSql"/> through the hourly rollup
    /// (<see cref="CeilingsRollupPlaceholder"/>, alias f) over whole hours [$5, $6). Each pair's newest hour comes from
    /// buckets in [$7, $6) ($7 is $5, or the oldest raw row's hour when later) and raw rows outside the rollup's hours. Plans
    /// live only in raw rows. It then reads one hour of raw rows for the newest resolving plan.
    /// <para>Every pair is returned with its newest hour as column six. A null collection time means
    /// <see cref="CeilingsOlderPlansSql"/> reads older plans, unless column seven says the newest row of that hour is over the
    /// capture cap (#14205): an older plan is not the one that pair runs with. The interval and io hourlies omit zero-interval (restart
    /// baseline) rows, so a database with only those has no pair, and a resolving plan on one gives way to a counted
    /// hour's.</para>
    /// </summary>
    internal static readonly string CeilingsNewestPlansRoutedSql = $@"
WITH seen AS
(
    SELECT f.query_hash, f.database_name, max(f.bucket) AS newest
    FROM {CeilingsRollupPlaceholder}
    WHERE f.server_id = $1
    AND   f.query_hash = ANY($2::text[])
    AND   f.database_name IS NOT NULL
    AND   f.bucket >= $7
    AND   f.bucket < $6
    GROUP BY f.query_hash, f.database_name
    UNION ALL
    SELECT s.query_hash, s.database_name, max(date_trunc('hour', s.collection_time))
    FROM collect.query_stats AS s
    WHERE s.server_id = $1
    AND   s.query_hash = ANY($2::text[])
    AND   s.database_name IS NOT NULL
    AND   s.collection_time >= $3
    AND   s.collection_time < $5
    GROUP BY s.query_hash, s.database_name
    UNION ALL
    SELECT s.query_hash, s.database_name, max(date_trunc('hour', s.collection_time))
    FROM collect.query_stats AS s
    WHERE s.server_id = $1
    AND   s.query_hash = ANY($2::text[])
    AND   s.database_name IS NOT NULL
    AND   s.collection_time >= $6
    AND   s.collection_time < $4
    GROUP BY s.query_hash, s.database_name
),
pairs AS
(
    SELECT seen.query_hash, seen.database_name, max(seen.newest) AS newest
    FROM seen
    GROUP BY seen.query_hash, seen.database_name
),
a AS MATERIALIZED
(
    SELECT p.query_hash, p.database_name, p.newest, w1.collection_time, w1.query_plan_xml, w1.query_plan_digest
    FROM pairs AS p
    LEFT JOIN LATERAL
    (
        SELECT s.collection_time, s.query_plan_xml, s.query_plan_digest
        FROM collect.query_stats AS s
        WHERE s.server_id = $1
        AND   s.query_hash = p.query_hash
        AND   s.database_name = p.database_name
        AND   s.collection_time >= p.newest
        AND   s.collection_time < p.newest + interval '1 hour'
        AND   s.collection_time >= $3
        AND   s.collection_time < $4
        AND   {NewestPlanResolves}
        ORDER BY s.collection_time DESC
        LIMIT 1
    ) AS w1 ON true
)
SELECT a.query_hash, a.database_name, a.collection_time,
       COALESCE(a.query_plan_xml, d.query_plan_xml) AS query_plan_xml, d.query_plan_gz, a.newest, COALESCE(w0.over_cap, false) AS too_large
FROM a
LEFT JOIN LATERAL
(
    SELECT {PlanOverCap("s.")} AS over_cap
    FROM collect.query_stats AS s
    WHERE a.collection_time IS NULL
    AND   s.server_id = $1
    AND   s.query_hash = a.query_hash
    AND   s.database_name = a.database_name
    AND   s.collection_time >= a.newest
    AND   s.collection_time < a.newest + interval '1 hour'
    AND   s.collection_time >= $3
    AND   s.collection_time < $4
    ORDER BY s.collection_time DESC, s.query_plan_xml_bytes DESC NULLS LAST
    LIMIT 1
) AS w0 ON true{PayloadDimensions.RoutedPlanContentLateral("ns", "CASE WHEN a.query_plan_xml IS NULL THEN a.query_plan_digest END", "d")}
ORDER BY a.query_hash, a.database_name";

    /// <summary>
    /// #11191: the second routed statement, for pairs returned with a null collection time (hashes $2, databases $3, newest
    /// hours $4) over [$5, $6). First the 6 hours below the oldest newest hour, floor clamped at $5 (#11315), then the rest
    /// of the window for pairs still unanswered. Runs only when needed, inside <see cref="PrefetchingScanRead"/>'s
    /// transaction, because the rows are read mostly from disk.
    /// </summary>
    internal static readonly string CeilingsOlderPlansSql = $@"
WITH missed AS MATERIALIZED
(
    SELECT m.query_hash, m.database_name, m.newest
    FROM unnest($2::text[], $3::text[], $4::timestamp[]) AS m (query_hash, database_name, newest)
),
lo AS MATERIALIZED
(
    SELECT greatest($5, min(m.newest) - interval '6 hours') AS lo
    FROM missed AS m
),
w2ag AS
(
    SELECT DISTINCT ON (s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL)
        s.query_hash, s.database_name, s.collection_time, s.query_plan_xml, s.query_plan_digest
    FROM collect.query_stats AS s
    JOIN missed AS m
      ON  m.query_hash = s.query_hash
      AND m.database_name = s.database_name
    WHERE s.server_id = $1
    AND   s.query_hash = ANY (ARRAY(SELECT DISTINCT m2.query_hash FROM missed AS m2))
    AND   s.collection_time >= $5
    AND   s.collection_time < $6
    AND   s.collection_time >= (SELECT l.lo FROM lo AS l)
    AND   (s.query_plan_xml IS NOT NULL OR s.query_plan_digest IS NOT NULL)
    ORDER BY s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL, s.collection_time DESC
),
w2a AS
(
    SELECT DISTINCT ON (c.query_hash, c.database_name)
        c.query_hash, c.database_name, c.collection_time, c.query_plan_xml, c.query_plan_digest
    FROM w2ag AS c
    WHERE (c.query_plan_xml IS NOT NULL
           OR {PlanContentExists("c.query_plan_digest")})
    ORDER BY c.query_hash, c.database_name, c.collection_time DESC
),
missed2 AS MATERIALIZED
(
    SELECT m.query_hash, m.database_name
    FROM missed AS m
    WHERE NOT EXISTS (SELECT 1 FROM w2a AS x WHERE x.query_hash = m.query_hash AND x.database_name = m.database_name)
),
w2bg AS
(
    SELECT DISTINCT ON (s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL)
        s.query_hash, s.database_name, s.collection_time, s.query_plan_xml, s.query_plan_digest
    FROM collect.query_stats AS s
    JOIN missed2 AS m
      ON  m.query_hash = s.query_hash
      AND m.database_name = s.database_name
    WHERE s.server_id = $1
    AND   s.query_hash = ANY (ARRAY(SELECT DISTINCT m2.query_hash FROM missed2 AS m2))
    AND   s.collection_time >= $5
    AND   s.collection_time < (SELECT l.lo FROM lo AS l)
    AND   (s.query_plan_xml IS NOT NULL OR s.query_plan_digest IS NOT NULL)
    ORDER BY s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL, s.collection_time DESC
),
w2b AS
(
    SELECT DISTINCT ON (c.query_hash, c.database_name)
        c.query_hash, c.database_name, c.collection_time, c.query_plan_xml, c.query_plan_digest
    FROM w2bg AS c
    WHERE (c.query_plan_xml IS NOT NULL
           OR {PlanContentExists("c.query_plan_digest")})
    ORDER BY c.query_hash, c.database_name, c.collection_time DESC
),
w2 AS
(
    SELECT * FROM w2a
    UNION ALL
    SELECT * FROM w2b
)
SELECT w2.query_hash, w2.database_name, w2.collection_time,
       COALESCE(w2.query_plan_xml, d.query_plan_xml) AS query_plan_xml, d.query_plan_gz
FROM w2{PayloadDimensions.RoutedPlanContentLateral("ns", "CASE WHEN w2.query_plan_xml IS NULL THEN w2.query_plan_digest END", "d")}
ORDER BY w2.query_hash, 3 DESC, w2.database_name";

    /// <summary>One hash's newest resolving stored plan in one database (#11191): the row's time and its plan text, gz resolved.</summary>
    internal readonly record struct CeilingsNewestPlan(string Hash, string Database, DateTime SeenUtc, string Xml);

    /// <summary>
    /// Reads and parses (<see cref="PerformanceMonitor.PlanAnalysis.ShowPlanParser"/>) the newest stored plan of each of
    /// <paramref name="queryHashes"/> per database inside [<paramref name="start"/>, <paramref name="end"/>). A plan with a
    /// missing-index request gives one <see cref="MissingIndexLinkSource"/> link (costliest request and distinct count, keyed
    /// as <see cref="PerformanceMonitor.PlanAnalysis.PlanAdvisoryAggregator"/> does). An unparsable plan links nothing.
    /// WithoutPlan counts hashes with no stored plan, PlanTooLarge those with a pair whose newest plan is over the capture cap (#14205).
    /// <para>Routed through the rollup where coverage allows (#11191), else raw (<see cref="CeilingsNewestPlansSql"/>). A
    /// failed or late second statement keeps the first's links and counts unanswered hashes in NotSearched (NotSearchedEnd,
    /// OlderPlanFailure). <paramref name="bound"/> covers all statements. The parse gets the same seconds from its own
    /// start. A first statement past the bound or cancelled throws. During the second statement or parse only the caller's
    /// <c>requestToken</c> (internal overload) propagates.</para>
    /// </summary>
    public static Task<CeilingsMissingIndexRead> ReadCeilingsMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, TimeSpan? bound, CancellationToken cancellationToken = default) =>
        ReadCeilingsMissingIndexLinksAsync(
            postgres, serverId, start, end, queryHashes, commandTimeoutSeconds, StoreCoverageOf, bound, cancellationToken);

    /// <summary>The store's measured rollup coverage, the one the missing_index read routes on.</summary>
    internal static readonly Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> StoreCoverageOf =
        async (source, ct) => (await ComposeStoreAvailability.GetRollupsAsync(source, ct)).Coverage;

    /// <summary><see cref="ReadCeilingsMissingIndexLinksAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyCollection{string}, int, TimeSpan?, CancellationToken)"/>
    /// with no bound but <paramref name="cancellationToken"/>.</summary>
    public static Task<CeilingsMissingIndexRead> ReadCeilingsMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        ReadCeilingsMissingIndexLinksAsync(postgres, serverId, start, end, queryHashes, commandTimeoutSeconds, (TimeSpan?)null, cancellationToken);

    /// <summary><see cref="ReadCeilingsMissingIndexLinksAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyCollection{string}, int, TimeSpan?, CancellationToken)"/>
    /// with no bound but <paramref name="cancellationToken"/>, on the coverage <paramref name="coverageOf"/> answers.</summary>
    internal static Task<CeilingsMissingIndexRead> ReadCeilingsMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        CancellationToken cancellationToken = default) =>
        ReadCeilingsMissingIndexLinksAsync(postgres, serverId, start, end, queryHashes, commandTimeoutSeconds, coverageOf, null, cancellationToken);

    /// <summary><see cref="ReadCeilingsMissingIndexLinksAsync(NpgsqlDataSource, int, DateTime, DateTime, IReadOnlyCollection{string}, int, TimeSpan?, CancellationToken)"/>
    /// with the plans read on the coverage <paramref name="coverageOf"/> answers (<see cref="ReadCeilingsNewestPlansAsync(NpgsqlDataSource, int, DateTime, DateTime, string[], int, Func{NpgsqlDataSource, CancellationToken, ValueTask{RollupCoverage}}, TimeSpan?, CancellationToken)"/>).</summary>
    internal static async Task<CeilingsMissingIndexRead> ReadCeilingsMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf,
        TimeSpan? bound, CancellationToken cancellationToken, CancellationToken? requestToken = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        ArgumentNullException.ThrowIfNull(coverageOf);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var links = hashes.ToDictionary(h => h, _ => new List<CeilingConsumerLink>(), StringComparer.Ordinal);
        var withPlan = new HashSet<string>(StringComparer.Ordinal);
        if (hashes.Length == 0)
        {
            var none = new HashSet<string>(StringComparer.Ordinal);
            return new(new Dictionary<string, IReadOnlyList<CeilingConsumerLink>>(StringComparer.Ordinal), none, none, OlderPlanEnd.None, null, none);
        }

        var request = requestToken ?? cancellationToken;
        using var boundSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (bound is { } span)
        {
            boundSource.CancelAfter(span);
        }

        var read = await ReadNewestPlansWithinAsync(
            postgres, serverId, start, end, hashes, commandTimeoutSeconds, coverageOf, boundSource, request);
        var plans = read.Plans;
        var notSearched = new HashSet<string>(read.NotSearched, StringComparer.Ordinal);
        var why = read.End;

        /* The parse has the read's bound as its own allowance from its start (#11385), and it still runs when the section's deadline or
           the bound ended during the older-plan statement, as the first statement's plans are already read. Only the request stops it
           with an exception. */
        using var parseSource = CancellationTokenSource.CreateLinkedTokenSource(request);
        if (bound is { } parseSpan)
        {
            parseSource.CancelAfter(parseSpan);
        }

        var parseToken = parseSource.Token;
        var endUtc = DateTime.SpecifyKind(end, DateTimeKind.Utc);
        var parseIndex = 0;
        foreach (var (hash, database, seen, xml) in plans)
        {
            TestOnlyBeforeCeilingsPlanParse.Value?.Invoke(parseIndex++, parseSource);
            if (!links.ContainsKey(hash))
            {
                continue;
            }

            withPlan.Add(hash);
            if (parseToken.IsCancellationRequested)
            {
                request.ThrowIfCancellationRequested();
                notSearched.Add(hash);
                why = why == OlderPlanEnd.Failed ? why : OlderPlanEnd.Bound;
                continue;
            }

            CeilingMissingIndex? index;
            try
            {
                index = CostliestRequest(xml, parseToken);
            }
            catch (OperationCanceledException) when (!request.IsCancellationRequested)
            {
                notSearched.Add(hash);
                why = why == OlderPlanEnd.Failed ? why : OlderPlanEnd.Bound;
                continue;
            }

            if (index is null)
            {
                continue;
            }

            var hoursBack = (int)Math.Floor((endUtc - seen).TotalHours) + 1;
            links[hash].Add(new CeilingConsumerLink(MissingIndexLinkSource, database, null, seen, hoursBack, index));
        }

        var tooLarge = new HashSet<string>(read.TooLarge, StringComparer.Ordinal);
        var withoutPlan = hashes.Where(h => !withPlan.Contains(h) && !notSearched.Contains(h) && !tooLarge.Contains(h)).ToHashSet(StringComparer.Ordinal);
        return new(
            links.ToDictionary(p => p.Key, p => (IReadOnlyList<CeilingConsumerLink>)p.Value, StringComparer.Ordinal),
            withoutPlan, notSearched, notSearched.Count == 0 ? OlderPlanEnd.None : why, read.Failure, tooLarge);
    }

    /// <summary>Test seam (#11385): runs before each plan of the parse, with the plan's position and the source of the parse's bound, so a
    /// test can end the bound between plans. Null parses with no hook.</summary>
    internal static readonly AsyncLocal<Action<int, CancellationTokenSource>?> TestOnlyBeforeCeilingsPlanParse = new();

    /// <summary>Test seam (#11385): the time the read has used when the older-plan statement is about to be sent, in place of the read's
    /// clock, so a test can put it past the read's seconds. Null reads the clock.</summary>
    internal static readonly AsyncLocal<Func<TimeSpan>?> TestOnlyReadElapsed = new();

    /// <summary>Test seam (#11385): receives the command timeout in seconds the older-plan statement is sent with. Null sends with no hook.</summary>
    internal static readonly AsyncLocal<Action<int>?> TestOnlyOlderPlansCommandTimeout = new();

    /// <summary>
    /// #11191: the newest resolving plan of each hash and database inside [<paramref name="start"/>,
    /// <paramref name="end"/>), and the hourly relation used (null for raw). Routed only on measured coverage where
    /// <see cref="PerfCastConsumerReader.PlanHourly"/> gives whole hours below the rollup's refresh ceiling, because an
    /// unmeasured io hourly is never trusted to hold a pair. Buckets start no lower than the oldest raw row's hour.
    /// </summary>
    internal static async Task<CeilingsPlansRead> ReadCeilingsNewestPlansAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, TimeSpan? bound, CancellationToken cancellationToken)
    {
        using var boundSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (bound is { } span)
        {
            boundSource.CancelAfter(span);
        }

        return await ReadNewestPlansWithinAsync(
            postgres, serverId, start, end, hashes, commandTimeoutSeconds, coverageOf, boundSource, cancellationToken);
    }

    /// <summary><see cref="ReadCeilingsNewestPlansAsync(NpgsqlDataSource, int, DateTime, DateTime, string[], int, Func{NpgsqlDataSource, CancellationToken, ValueTask{RollupCoverage}}, TimeSpan?, CancellationToken)"/>
    /// under <paramref name="boundSource"/>, the read's bound (linked to the read's own deadline), where only <paramref name="requestToken"/>
    /// propagates out of the older-plan statement (#11385).</summary>
    private static async Task<CeilingsPlansRead> ReadNewestPlansWithinAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationTokenSource boundSource,
        CancellationToken requestToken)
    {
        var clock = Stopwatch.StartNew();
        var boundToken = boundSource.Token;
        var coverage = await StoreReadDeadline.WithinAsync(async t => await coverageOf(postgres, t), boundToken);
        var (_, plan) = PerfCastConsumerReader.PlanHourly(coverage, TimescaleSupport.QueryStatsHourlyView, start, end);
        if (plan is null)
        {
            var (rawPlans, rawTooLarge) = await StoreReadDeadline.WithinAsync(
                t => ReadNewestPlansAsync(postgres, CeilingsNewestPlansSql, serverId, start, end, hashes, commandTimeoutSeconds, t), boundToken);
            return new(rawPlans, null, [], rawTooLarge);
        }

        var rollupLow = plan.From;
        if (coverage.RawOldestOf("query_stats") is DateTime oldest)
        {
            var floorHour = new DateTime(oldest.Year, oldest.Month, oldest.Day, oldest.Hour, 0, 0, DateTimeKind.Unspecified);
            rollupLow = floorHour > plan.From ? floorHour : plan.From;
        }

        var sql = CeilingsNewestPlansRoutedSql.Replace(CeilingsRollupPlaceholder, plan.Relation, StringComparison.Ordinal);
        var (plans, notSearched, tooLarge, why, failure) = await ReadRoutedNewestPlansAsync(
            postgres, sql, serverId, start, end, hashes, commandTimeoutSeconds, (plan.From, plan.To, rollupLow), clock, requestToken, boundToken);
        return new(plans, plan.Relation, notSearched, tooLarge, why, failure);
    }

    /// <summary><see cref="ReadCeilingsNewestPlansAsync(NpgsqlDataSource, int, DateTime, DateTime, string[], int, Func{NpgsqlDataSource, CancellationToken, ValueTask{RollupCoverage}}, TimeSpan?, CancellationToken)"/>
    /// with no bound but <paramref name="cancellationToken"/>.</summary>
    internal static Task<CeilingsPlansRead> ReadCeilingsNewestPlansAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken cancellationToken) =>
        ReadCeilingsNewestPlansAsync(postgres, serverId, start, end, hashes, commandTimeoutSeconds, coverageOf, null, cancellationToken);

    /// <summary>Test seam (#11191): runs just before the older-plan statement is sent, with the token it reads under, so a test can count the
    /// sends, or fail or stall one. Null sends it with no hook.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeOlderPlansRead = new();

    /// <summary>
    /// #11191: the routed read's two statements. The second runs only for pairs with no plan and none over the cap, in
    /// <see cref="PrefetchingScanRead"/>'s transaction, with what the first left of
    /// <paramref name="commandTimeoutSeconds"/> on <paramref name="clock"/>. <paramref name="boundToken"/> abandons it.
    /// <para>A failed or late second statement keeps the first's plans and returns unanswered hashes as not searched. Only
    /// the caller's <paramref name="cancellationToken"/>, or a failure or bound end in the first statement, propagates. Rows
    /// keep <see cref="CeilingsNewestPlansSql"/>'s order, taken from the first statement so the store's collation decides.</para>
    /// </summary>
    private static async Task<(IReadOnlyList<CeilingsNewestPlan> Plans, IReadOnlyList<string> NotSearched, IReadOnlyList<string> TooLarge, OlderPlanEnd End, Exception? Failure)> ReadRoutedNewestPlansAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        (DateTime From, DateTime To, DateTime Low) rollup, Stopwatch clock, CancellationToken cancellationToken,
        CancellationToken boundToken)
    {
        var found = new List<(int HashRank, int PairRank, CeilingsNewestPlan Plan)>();
        var ranks = new Dictionary<(string Hash, string Database), (int HashRank, int PairRank)>();
        var missed = new List<(string Hash, string Database, DateTime Newest)>();
        var tooLarge = new List<string>();
        await StoreReadDeadline.WithinAsync(async t =>
        {
            await using (var command = postgres.CreateCommand(sql))
            {
                command.CommandTimeout = commandTimeoutSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
                command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(DateTime.SpecifyKind(rollup.From, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(DateTime.SpecifyKind(rollup.To, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(DateTime.SpecifyKind(rollup.Low, DateTimeKind.Unspecified));
                await using var reader = await command.ExecuteReaderAsync(t);
                string? previousHash = null;
                var hashRank = -1;
                var pairRank = 0;
                while (await reader.ReadAsync(t))
                {
                    var hash = reader.GetString(0);
                    var database = reader.GetString(1);
                    if (!string.Equals(hash, previousHash, StringComparison.Ordinal))
                    {
                        hashRank++;
                        previousHash = hash;
                    }

                    ranks[(hash, database)] = (hashRank, pairRank++);
                    if (reader.IsDBNull(2))
                    {
                        if (reader.GetBoolean(6))
                        {
                            tooLarge.Add(hash);
                        }
                        else
                        {
                            missed.Add((hash, database, reader.GetDateTime(5)));
                        }

                        continue;
                    }

                    var xml = PayloadDimensions.ResolveContent(
                        reader.IsDBNull(3) ? null : reader.GetString(3),
                        reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4));
                    if (!string.IsNullOrEmpty(xml))
                    {
                        found.Add((hashRank, pairRank - 1, new CeilingsNewestPlan(hash, database, DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), xml)));
                    }
                }
            }

            return 0;
        }, boundToken);

        var notSearched = new List<string>();
        var ended = OlderPlanEnd.None;
        Exception? failure = null;
        if (missed.Count > 0)
        {
            var elapsed = TestOnlyReadElapsed.Value?.Invoke() ?? clock.Elapsed;
            var remaining = commandTimeoutSeconds - (int)Math.Floor(elapsed.TotalSeconds);
            try
            {
                if (remaining <= 0)
                {
                    ended = OlderPlanEnd.Bound;
                    notSearched.AddRange(missed.Select(m => m.Hash).Distinct(StringComparer.Ordinal));
                    return (OrderedPlans(found), notSearched, tooLarge, ended, null);
                }

                if (TestOnlyBeforeOlderPlansRead.Value is { } seam)
                {
                    await seam(boundToken);
                }

                var older = await StoreReadDeadline.WithinAsync(
                    t => ReadOlderPlansAsync(postgres, serverId, start, end, missed, remaining, t), boundToken);
                foreach (var row in older)
                {
                    var (hashRank, pairRank) = ranks[(row.Hash, row.Database)];
                    found.Add((hashRank, pairRank, row));
                }
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                /* A command timeout, the read's bound and the section's deadline are the read's own time. Anything else is a failure. */
                var ownTime = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException
                    || ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled };
                ended = ownTime ? OlderPlanEnd.Bound : OlderPlanEnd.Failed;
                failure = ownTime ? null : ex;
                notSearched.AddRange(missed.Select(m => m.Hash).Distinct(StringComparer.Ordinal));
            }
        }

        return (OrderedPlans(found), notSearched, tooLarge, ended, failure);
    }

    private static List<CeilingsNewestPlan> OrderedPlans(List<(int HashRank, int PairRank, CeilingsNewestPlan Plan)> found) =>
        found.OrderBy(f => f.HashRank).ThenByDescending(f => f.Plan.SeenUtc).ThenBy(f => f.PairRank).Select(f => f.Plan).ToList();

    /// <summary><see cref="CeilingsOlderPlansSql"/> for <paramref name="missed"/> pairs, in a <see cref="PrefetchingScanRead"/> transaction.
    /// A row whose plan does not resolve is left out.</summary>
    private static async Task<List<CeilingsNewestPlan>> ReadOlderPlansAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, List<(string Hash, string Database, DateTime Newest)> missed,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var plans = new List<CeilingsNewestPlan>();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await PrefetchingScanRead.BeginAsync(connection, commandTimeoutSeconds, cancellationToken);
        await using (var command = new NpgsqlCommand(CeilingsOlderPlansSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            TestOnlyOlderPlansCommandTimeout.Value?.Invoke(command.CommandTimeout);
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, missed.Select(m => m.Hash).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, missed.Select(m => m.Database).ToArray());
            command.Parameters.AddWithValue(
                NpgsqlDbType.Array | NpgsqlDbType.Timestamp, missed.Select(m => DateTime.SpecifyKind(m.Newest, DateTimeKind.Unspecified)).ToArray());
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var xml = PayloadDimensions.ResolveContent(
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4));
                if (!string.IsNullOrEmpty(xml))
                {
                    plans.Add(new(reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), xml));
                }
            }
        }

        await transaction.CommitAsync(cancellationToken);
        return plans;
    }

    /// <summary>The newest plans read (<c>ReadCeilingsNewestPlansAsync</c>): the plans, the hourly relation the read took (null for
    /// the raw read), the hashes whose pairs the older-plan statement did not answer (#11191), and the hashes with a pair whose newest plan is
    /// over the capture cap (#14205). Deconstructs as (plans, relation).</summary>
    internal readonly record struct CeilingsPlansRead(
        IReadOnlyList<CeilingsNewestPlan> Plans, string? Relation, IReadOnlyList<string> NotSearched, IReadOnlyList<string> TooLarge,
        OlderPlanEnd End = OlderPlanEnd.None, Exception? Failure = null)
    {
        internal void Deconstruct(out IReadOnlyList<CeilingsNewestPlan> plans, out string? relation)
        {
            plans = Plans;
            relation = Relation;
        }
    }

    /// <summary>#11191: <see cref="CeilingsNewestPlansSql"/>, the raw read, whatever the route.</summary>
    internal static async Task<IReadOnlyList<CeilingsNewestPlan>> ReadCeilingsNewestPlansRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        (await ReadNewestPlansAsync(postgres, CeilingsNewestPlansSql, serverId, start, end, hashes, commandTimeoutSeconds, cancellationToken)).Plans;

    /// <summary>Runs <see cref="CeilingsNewestPlansSql"/> and resolves each row's plan text-else-gz (<see cref="PayloadDimensions.ResolveContent"/>),
    /// keeping the rows whose plan resolves, and the hashes with a pair whose newest plan is over the capture cap (#14205).</summary>
    private static async Task<(IReadOnlyList<CeilingsNewestPlan> Plans, IReadOnlyList<string> TooLarge)> ReadNewestPlansAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var plans = new List<CeilingsNewestPlan>();
        var tooLarge = new List<string>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetBoolean(5))
            {
                tooLarge.Add(reader.GetString(0));
                continue;
            }

            var xml = PayloadDimensions.ResolveContent(
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4));
            if (string.IsNullOrEmpty(xml))
            {
                continue;
            }

            plans.Add(new(reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), xml));
        }

        return (plans, tooLarge);
    }

    /// <summary>The costliest missing-index request of one plan by the parser's impact (the first on a tie), with the count of the plan's
    /// distinct requests. Null when the plan holds none or does not parse.</summary>
    internal static CeilingMissingIndex? CostliestRequest(string planXml, CancellationToken cancellationToken)
    {
        PerformanceMonitor.PlanAnalysis.ParsedPlan plan;
        try
        {
            plan = PerformanceMonitor.PlanAnalysis.ShowPlanParser.Parse(planXml, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        if (plan.ParseError != null)
        {
            return null;
        }

        var distinct = new Dictionary<string, PerformanceMonitor.PlanAnalysis.MissingIndex>(StringComparer.OrdinalIgnoreCase);
        foreach (var idx in plan.AllMissingIndexes)
        {
            var key = $"{idx.Schema}.{idx.Table}|{idx.CreateStatement}";
            if (!distinct.TryGetValue(key, out var existing) || idx.Impact > existing.Impact)
            {
                distinct[key] = idx;
            }
        }

        if (distinct.Count == 0)
        {
            return null;
        }

        var top = distinct.Values.Aggregate((best, next) => next.Impact > best.Impact ? next : best);
        return new CeilingMissingIndex(
            $"{top.Schema}.{top.Table}", top.EqualityColumns.ToList(), top.InequalityColumns.ToList(), top.IncludeColumns.ToList(), distinct.Count);
    }

    /// <summary>
    /// The oldest instant the spill source reaches, when after <paramref name="start"/>, else null (#10533). Spills read raw
    /// <c>collect.query_stats</c> only, since no rollup keeps <c>delta_spills</c>. Decided as
    /// <see cref="ComposeStoreAvailability.BuildRetentionNotice"/>: no rollups means raw never ages out. Else the measured
    /// oldest raw row, else <see cref="TimescaleSupport.RawRetentionSpan"/> back from <paramref name="nowUtc"/>. Never older
    /// than what get_query_trend still serves from raw (<see cref="DurationTrendRouting.ShouldUseRawTier"/>).
    /// </summary>
    public static async Task<DateTime?> ReadSpillReachFloorAsync(
        NpgsqlDataSource postgres, DateTime start, DateTime nowUtc,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>>? rollupsOf = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var (rollups, coverage) = rollupsOf is null
            ? await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken)
            : await rollupsOf(postgres, cancellationToken);
        return SpillReachFloor(rollups, coverage, start, nowUtc);
    }

    /// <summary>The decision <see cref="ReadSpillReachFloorAsync"/> reads its inputs for.</summary>
    internal static DateTime? SpillReachFloor(RollupAvailability rollups, RollupCoverage coverage, DateTime start, DateTime nowUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        /* #8549: wait_stats_daily is a plain view on a store without TimescaleDB, so those two flags alone do not make a tiered store. */
        if ((rollups with { WaitStatsDaily = false, WaitStatsHourly = false }) == RollupAvailability.None)
        {
            return null;
        }

        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        var floor = coverage.RawOldestOf("query_stats") is { } oldest
            ? DateTime.SpecifyKind(oldest, DateTimeKind.Utc)
            : now - TimescaleSupport.RawRetentionSpan;

        /* A spill link calls get_query_trend, which serves a window from raw only when its start passes ShouldUseRawTier (the hourly tier
           carries no spills), so the reach is also that boundary, one hour inside it for the link's whole hours back. Raw rows a paused purge
           kept past it are no reach either. */
        var trendRawFloor = now - TimescaleSupport.RawRetentionSpan + DurationTrendRouting.RawTierMargin + TimeSpan.FromHours(1);
        if (trendRawFloor > floor)
        {
            floor = trendRawFloor;
        }

        return floor > DateTime.SpecifyKind(start, DateTimeKind.Utc) ? floor : null;
    }
}
