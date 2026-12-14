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

/// <summary>The missing_index links of the listed query hashes (#11159), keyed by hash, and how many listed hashes have no stored plan in
/// the window, so an absent link is not read as a plan that asks for nothing. <paramref name="NotSearched"/> counts the listed hashes with at
/// least one pair the read did not finish (#11191, #11385): the older-plan statement failed or ran past the read's bound, or the parse
/// stopped at the bound before reaching a plan of theirs. Such a hash can still show a link from a sibling database. They are not in
/// <paramref name="WithoutPlan"/>, which counts only a hash whose whole window was searched. <paramref name="NotSearchedEnd"/> says why, and
/// <paramref name="OlderPlanFailure"/> is the exception of a failed older-plan statement, for the caller to log.</summary>
public sealed record CeilingsMissingIndexRead(
    IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>> Links, int WithoutPlan, int NotSearched = 0,
    OlderPlanEnd NotSearchedEnd = OlderPlanEnd.None, Exception? OlderPlanFailure = null);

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
    /// #10536: the change class <c>record_perfcast_applied_change</c> takes for acting on a link of <paramref name="source"/>, so a link
    /// says which class to record, and the ceilings section ranks a consumer by its links' classes. A forced plan and an automatic tuning
    /// recommendation (FORCE_LAST_GOOD_PLAN) are plan forces. A spill's direct fix is a memory grant hint or a rewrite, a query change. A
    /// missing index request's fix is an index (#11159). Any other source has no class and never ranks a consumer.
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
    /// The findings of the query hashes in $2 inside [$3, $4). Forced plans and automatic tuning recommendations are keyed by
    /// (database, query_id), so each reaches a hash through collect.query_store_text, whose query_hash the Query Store collector fills in
    /// the same CONVERT(varchar(64), ..., 1) form query_stats keys its query_hash by. A text row whose hash is NULL is not filled yet and
    /// names no consumer. Spills read collect.query_stats by its own query_hash. One row per source, database and query id, newest
    /// sighting first: forced plans and plan corrections each give one link per query id, since their tools take one, and spills one per
    /// database. A plan correction row without a recommendation name is a database state row get_plan_corrections does not list, so it
    /// links nothing. A row without a database names no tool argument and is left out.
    /// </summary>
    internal const string CeilingsLinksSql = @"
SELECT t.query_hash, 'forced_plan' AS source, f.database_name, f.query_id, max(f.collection_time) AS seen
FROM collect.query_store_forced_plans AS f
JOIN collect.query_store_text AS t
  ON  t.server_id = f.server_id
  AND t.database_name = f.database_name
  AND t.query_id = f.query_id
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
    /// <paramref name="end"/>), in one statement with the hashes as an array parameter. Each listed hash maps to its links, newest sighting
    /// first, and a hash with none maps to an empty list.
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
    /// #11159: the newest stored plan of each query hash in $2 and each database inside [$3, $4). A row holds a plan in its own column or
    /// through its digest in collect.query_plan_dim, as text or as gzip bytes (#2069), so both forms are projected and the C# side resolves
    /// text-else-gz (<see cref="PayloadDimensions.ResolveContent"/>). The newest row whose plan content resolves decides, so a recompiled
    /// plan without a request ends the link, and a row whose digest names a pruned dimension row gives way to the next-older row in the
    /// window, as analyze_query_plan falls back past it. That tool's oversized-plan backlog fallback is not read here. The rows are first
    /// grouped by hash, database, digest and whether the row holds its own text, and only each group's newest row is probed: inside one
    /// group every row resolves or none does (a row's own text always resolves, and a digest-only row resolves exactly when its dimension
    /// row holds text or gz), so the newest resolving group row per hash and database is the newest resolving row. The probe reads only
    /// the dimension's null flags, and only the deciding row's plan is joined. This raw read runs wherever the measured rollup coverage
    /// gives no hourly plan: a coverage that is not measured (a store without TimescaleDB, a failed probe), and a measured rollup that
    /// serves no whole hour of the window. Where the measured coverage gives one, <see cref="CeilingsNewestPlansRoutedSql"/> and
    /// <see cref="CeilingsOlderPlansSql"/> run in its place (#11191).
    /// </summary>
    internal static readonly string CeilingsNewestPlansSql = $@"
SELECT n.query_hash, n.database_name, n.collection_time,
       COALESCE(n.query_plan_xml, d.query_plan_xml) AS query_plan_xml, d.query_plan_gz
FROM
(
    SELECT DISTINCT ON (c.query_hash, c.database_name)
        c.query_hash, c.database_name, c.collection_time, c.query_plan_xml, c.query_plan_digest
    FROM
    (
        SELECT DISTINCT ON (s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL)
            s.query_hash, s.database_name, s.collection_time, s.query_plan_xml, s.query_plan_digest
        FROM collect.query_stats AS s
        WHERE s.server_id = $1
        AND   s.collection_time >= $3
        AND   s.collection_time < $4
        AND   s.query_hash = ANY($2::text[])
        AND   s.database_name IS NOT NULL
        AND   (s.query_plan_xml IS NOT NULL OR s.query_plan_digest IS NOT NULL)
        ORDER BY s.query_hash, s.database_name, s.query_plan_digest, s.query_plan_xml IS NOT NULL, s.collection_time DESC
    ) AS c
    WHERE c.query_plan_xml IS NOT NULL
    OR    {PlanContentExists("c.query_plan_digest")}
    ORDER BY c.query_hash, c.database_name, c.collection_time DESC
) AS n{PayloadDimensions.RoutedPlanContentLateral("ns", "CASE WHEN n.query_plan_xml IS NULL THEN n.query_plan_digest END", "d")}
ORDER BY n.query_hash, n.collection_time DESC, n.database_name";

    /* A row's plan resolves: its own text, or a dimension row of its digest that holds text or gz. */
    private static readonly string NewestPlanResolves = $@"(s.query_plan_xml IS NOT NULL
           OR {PlanContentExists("s.query_plan_digest")})";

    /// <summary>
    /// A plan's content exists where its stamp routes it (#11516): an EXISTS over the routed read
    /// (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>) for the digest <paramref name="digestExpr"/> that holds text or gz, so a
    /// dimension row holding neither does not count. A digest with no stamp reads its <c>query_plan_dim</c> row.
    /// </summary>
    private static string PlanContentExists(string digestExpr) =>
        "EXISTS (SELECT 1 FROM (SELECT 1 AS one) AS o"
        + PayloadDimensions.RoutedPlanContentLateral("pes", digestExpr, "pec")
        + "\n WHERE (pec.query_plan_xml IS NOT NULL OR pec.query_plan_gz IS NOT NULL))";

    /// <summary>
    /// #11191: the first of the two statements that answer <see cref="CeilingsNewestPlansSql"/>'s rows through the measured hourly rollup, for
    /// a coverage whose hourly plan (<see cref="PerfCastConsumerReader.PlanHourly"/>) gives a relation (<see cref="CeilingsRollupPlaceholder"/>,
    /// alias f) and the whole hours [$5, $6) it serves. It runs only there, so the rollup is read only below its measured refresh ceiling, and
    /// the raw read runs everywhere else, a coverage that is not measured included. Each (hash, database) pair of the hashes in $2 and its
    /// newest hour come from that relation's buckets in [$7, $6) ($7 is the rollup's first whole hour $5, or the measured oldest raw row's
    /// hour when that is later) and from the raw query_stats rows below and above the rollup's hours, [$3, $5) and [$6, $4), every raw row
    /// counted, a zero sample interval included. Plans live only in raw rows, so a bucket below the oldest raw row holds no plan to find and
    /// is not read. Each pair then reads one hour of raw rows: its newest row in [newest, newest + 1 hour) inside [$3, $4) whose plan
    /// resolves, newest first (w1). Every pair is returned, in hash and database order, with its newest hour as the sixth column. A pair
    /// whose newest hour holds no resolving plan has a null collection time, and <see cref="CeilingsOlderPlansSql"/> reads the older plans of
    /// those pairs. The first five output columns and their order are <see cref="CeilingsNewestPlansSql"/>'s. The interval and io hourlies
    /// leave zero-interval (restart baseline) rows out, so two cases answer differently from the raw read: a database whose only rows for a
    /// hash in the rollup's hours are zero-interval rows has no pair, so no plan, and a pair whose newest resolving plan is on a
    /// zero-interval row in a rollup hour later than its newest hour with counted rows reads that newest counted hour, and shows its plan
    /// where that hour holds one.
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
       COALESCE(a.query_plan_xml, d.query_plan_xml) AS query_plan_xml, d.query_plan_gz, a.newest
FROM a{PayloadDimensions.RoutedPlanContentLateral("ns", "CASE WHEN a.query_plan_xml IS NULL THEN a.query_plan_digest END", "d")}
ORDER BY a.query_hash, a.database_name";

    /// <summary>
    /// #11191: the second statement of the routed read, for the pairs <see cref="CeilingsNewestPlansRoutedSql"/> returned with a null collection
    /// time: their hashes ($2), databases ($3) and newest hours ($4) as parallel arrays, over the window [$5, $6). It reads their older plans
    /// together in two passes (w2), grouped by hash, database, digest and whether the row holds its own text as the raw read groups them: the
    /// first pass reads the 6 hours below the oldest newest hour, up to the window's end, with its floor clamped at the window's start ($5,
    /// #11315), and the second reads the rest of the window, down to $5, for the pairs the first pass left unanswered, so a pair still finds
    /// its next-older resolving row and the server's raw batches are read once for all of them, not once for each. Its five output columns
    /// and their order are <see cref="CeilingsNewestPlansSql"/>'s. It runs only when the first statement returned such a pair, in the
    /// transaction <see cref="PrefetchingScanRead"/> opens: the pairs' rows are read in full, which is mostly disk reads.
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
    /// Reads the newest stored plan of each of <paramref name="queryHashes"/> and each database on one server inside
    /// [<paramref name="start"/>, <paramref name="end"/>) in one statement (two on the routed read), and parses each with the shared parser
    /// (<see cref="PerformanceMonitor.PlanAnalysis.ShowPlanParser"/>). A plan that holds a missing-index request gives one
    /// <see cref="MissingIndexLinkSource"/> link for that hash and database: the costliest request by impact, and the count of distinct
    /// requests (keyed on table and request, as <see cref="PerformanceMonitor.PlanAnalysis.PlanAdvisoryAggregator"/> keys them). A plan
    /// that does not parse links nothing. WithoutPlan counts the listed hashes with no stored plan in any database of the window. The
    /// plans are read on the store's measured rollup coverage (#11191): where it gives an hourly plan, the pairs and their newest hours
    /// come from the rollup's hours and the raw rows around them (<see cref="CeilingsNewestPlansRoutedSql"/>), and a database whose only
    /// rows for a hash in the rollup's hours are zero-interval rows shows no link, and a newest plan on a zero-interval row in a later
    /// rollup hour than the pair's newest counted hour gives way to that hour's plan. The older plans of the pairs whose newest hour holds
    /// none are read by a second statement (<see cref="CeilingsOlderPlansSql"/>), under the same <paramref name="commandTimeoutSeconds"/>.
    /// When it fails or runs past that bound, the first statement's links stand, and the hashes of the pairs it did not answer are counted in
    /// NotSearched, not in WithoutPlan, with the reason in NotSearchedEnd (a failure's exception in OlderPlanFailure). <paramref name="bound"/>
    /// is the time the whole read has for its statements, and the read abandons a statement that has not answered by then (null: only
    /// <paramref name="cancellationToken"/> stops it). The plan parse has the same seconds from its own start, parses no plan after them,
    /// and counts the hash of a plan it did not parse in NotSearched. A first statement that runs past the bound or past <paramref name="cancellationToken"/> (the section's deadline)
    /// throws. During the older-plan statement or the parse, only the caller's own request (the internal overload's <c>requestToken</c>,
    /// default <paramref name="cancellationToken"/>) propagates, and the section's deadline ending there is a bound end. Everywhere else, a
    /// coverage that is not measured included, the raw read (<see cref="CeilingsNewestPlansSql"/>) runs.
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
            return new(new Dictionary<string, IReadOnlyList<CeilingConsumerLink>>(StringComparer.Ordinal), 0);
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

        return new(
            links.ToDictionary(p => p.Key, p => (IReadOnlyList<CeilingConsumerLink>)p.Value, StringComparer.Ordinal),
            hashes.Count(h => !withPlan.Contains(h) && !notSearched.Contains(h)),
            notSearched.Count, notSearched.Count == 0 ? OlderPlanEnd.None : why, read.Failure);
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
    /// #11191: the newest resolving plan of each hash in <paramref name="hashes"/> and each database inside [<paramref name="start"/>,
    /// <paramref name="end"/>), and the hourly relation the read took (null for the raw read). The routed read runs only on a measured
    /// coverage: <see cref="PerfCastConsumerReader.PlanHourly"/> over the query_stats hourlies gives the relation and the whole hours it
    /// serves, below the rollup's measured refresh ceiling, and <see cref="CeilingsNewestPlansRoutedSql"/> reads them, then
    /// <see cref="CeilingsOlderPlansSql"/> the older plans of the pairs it left unanswered (<see cref="ReadRoutedNewestPlansAsync"/>). A null plan (a
    /// coverage that is not measured, or a measured rollup that serves no whole hour of the window) runs <see cref="CeilingsNewestPlansSql"/>,
    /// so an unmeasured io hourly, filled only to its last refresh, is never trusted to hold a pair. The rollup's buckets start no lower than
    /// the hour of the oldest raw query_stats row the coverage measured, and where it measured none they start at the plan's first hour.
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
            return new(
                await StoreReadDeadline.WithinAsync(
                    t => ReadNewestPlansAsync(postgres, CeilingsNewestPlansSql, serverId, start, end, hashes, commandTimeoutSeconds, t), boundToken),
                null, [], OlderPlanEnd.None, null);
        }

        var rollupLow = plan.From;
        if (coverage.RawOldestOf("query_stats") is DateTime oldest)
        {
            var floorHour = new DateTime(oldest.Year, oldest.Month, oldest.Day, oldest.Hour, 0, 0, DateTimeKind.Unspecified);
            rollupLow = floorHour > plan.From ? floorHour : plan.From;
        }

        var sql = CeilingsNewestPlansRoutedSql.Replace(CeilingsRollupPlaceholder, plan.Relation, StringComparison.Ordinal);
        var (plans, notSearched, why, failure) = await ReadRoutedNewestPlansAsync(
            postgres, sql, serverId, start, end, hashes, commandTimeoutSeconds, (plan.From, plan.To, rollupLow), clock, requestToken, boundToken);
        return new(plans, plan.Relation, notSearched, why, failure);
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
    /// #11191: the routed read's two statements. <see cref="CeilingsNewestPlansRoutedSql"/> returns every pair, and
    /// <see cref="CeilingsOlderPlansSql"/> then reads the older plans of the pairs it returned with no plan, only when there is one, in the
    /// transaction <see cref="PrefetchingScanRead"/> opens. The second statement's command timeout is what the first left of
    /// <paramref name="commandTimeoutSeconds"/>, measured on <paramref name="clock"/>, and <paramref name="boundToken"/> abandons a statement
    /// that is still running when the read's bound ends. A second statement that fails or runs past the bound, with no time left for it,
    /// or cut short by the section's deadline leaves the first one's plans standing, and the hashes of the pairs it did not answer are
    /// returned as not searched, with the end (the bound, or a failure and its exception). Only a cancellation of
    /// <paramref name="cancellationToken"/>, the caller's request, propagates. A failure of the first statement, or the bound ending
    /// during it, propagates.
    /// The rows come back in <see cref="CeilingsNewestPlansSql"/>'s order, hash, newest first, database, with the hash and database order
    /// taken from the first statement's, so the store's collation decides it as it does there.
    /// </summary>
    private static async Task<(IReadOnlyList<CeilingsNewestPlan> Plans, IReadOnlyList<string> NotSearched, OlderPlanEnd End, Exception? Failure)> ReadRoutedNewestPlansAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        (DateTime From, DateTime To, DateTime Low) rollup, Stopwatch clock, CancellationToken cancellationToken,
        CancellationToken boundToken)
    {
        var found = new List<(int HashRank, int PairRank, CeilingsNewestPlan Plan)>();
        var ranks = new Dictionary<(string Hash, string Database), (int HashRank, int PairRank)>();
        var missed = new List<(string Hash, string Database, DateTime Newest)>();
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
                        missed.Add((hash, database, reader.GetDateTime(5)));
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
                    return (OrderedPlans(found), notSearched, ended, null);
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

        return (OrderedPlans(found), notSearched, ended, failure);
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
    /// the raw read), and the hashes whose pairs the older-plan statement did not answer (#11191). Deconstructs as (plans, relation).</summary>
    internal readonly record struct CeilingsPlansRead(
        IReadOnlyList<CeilingsNewestPlan> Plans, string? Relation, IReadOnlyList<string> NotSearched, OlderPlanEnd End = OlderPlanEnd.None,
        Exception? Failure = null)
    {
        internal void Deconstruct(out IReadOnlyList<CeilingsNewestPlan> plans, out string? relation)
        {
            plans = Plans;
            relation = Relation;
        }
    }

    /// <summary>#11191: <see cref="CeilingsNewestPlansSql"/>, the raw read, whatever the route.</summary>
    internal static Task<IReadOnlyList<CeilingsNewestPlan>> ReadCeilingsNewestPlansRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        ReadNewestPlansAsync(postgres, CeilingsNewestPlansSql, serverId, start, end, hashes, commandTimeoutSeconds, cancellationToken);

    /// <summary>Runs <see cref="CeilingsNewestPlansSql"/> and resolves each row's plan text-else-gz (<see cref="PayloadDimensions.ResolveContent"/>),
    /// keeping the rows whose plan resolves.</summary>
    private static async Task<IReadOnlyList<CeilingsNewestPlan>> ReadNewestPlansAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, string[] hashes, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var plans = new List<CeilingsNewestPlan>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var xml = PayloadDimensions.ResolveContent(
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4));
            if (string.IsNullOrEmpty(xml))
            {
                continue;
            }

            plans.Add(new(reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), xml));
        }

        return plans;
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
    /// The oldest instant the spill source reaches on this store when that is after <paramref name="start"/>, else null (#10533). Spills read
    /// raw <c>collect.query_stats</c> only, and no rollup keeps <c>delta_spills</c>. The reach is decided the way the Custom Views retention
    /// notice decides a raw route's (<see cref="ComposeStoreAvailability.BuildRetentionNotice"/>): a store with no rollups (plain PostgreSQL)
    /// never drops raw by age, so it reaches the whole lookback. On a store with rollups the oldest raw row the coverage probe measured decides,
    /// and where it measured none, the raw tier's retention (<see cref="TimescaleSupport.RawRetentionSpan"/>) back from <paramref name="nowUtc"/>,
    /// since retention drops rows by age. It is never older than the oldest window start get_query_trend still serves from raw
    /// (<see cref="DurationTrendRouting.ShouldUseRawTier"/>), since its hourly tier carries no spills.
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
