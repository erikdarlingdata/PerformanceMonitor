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

/// <summary>The missing_index links of the listed query hashes (#11159), keyed by hash, and how many listed hashes have no stored plan in
/// the window, so an absent link is not read as a plan that asks for nothing.</summary>
public sealed record CeilingsMissingIndexRead(IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>> Links, int WithoutPlan);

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
    /// the dimension's null flags, and only the deciding row's plan is joined.
    /// </summary>
    internal const string CeilingsNewestPlansSql = @"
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
    OR    EXISTS
          (
              SELECT 1
              FROM collect.query_plan_dim AS p
              WHERE p.digest = c.query_plan_digest
              AND   (p.query_plan_xml IS NOT NULL OR p.query_plan_gz IS NOT NULL)
          )
    ORDER BY c.query_hash, c.database_name, c.collection_time DESC
) AS n
LEFT JOIN collect.query_plan_dim AS d
  ON  n.query_plan_xml IS NULL
  AND d.digest = n.query_plan_digest
ORDER BY n.query_hash, n.collection_time DESC, n.database_name";

    /// <summary>
    /// Reads the newest stored plan of each of <paramref name="queryHashes"/> and each database on one server inside
    /// [<paramref name="start"/>, <paramref name="end"/>) in one statement, and parses each with the shared parser
    /// (<see cref="PerformanceMonitor.PlanAnalysis.ShowPlanParser"/>). A plan that holds a missing-index request gives one
    /// <see cref="MissingIndexLinkSource"/> link for that hash and database: the costliest request by impact, and the count of distinct
    /// requests (keyed on table and request, as <see cref="PerformanceMonitor.PlanAnalysis.PlanAdvisoryAggregator"/> keys them). A plan
    /// that does not parse links nothing. WithoutPlan counts the listed hashes with no stored plan in any database of the window.
    /// </summary>
    public static async Task<CeilingsMissingIndexRead> ReadCeilingsMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> queryHashes,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var links = hashes.ToDictionary(h => h, _ => new List<CeilingConsumerLink>(), StringComparer.Ordinal);
        var withPlan = new HashSet<string>(StringComparer.Ordinal);
        if (hashes.Length == 0)
        {
            return new(new Dictionary<string, IReadOnlyList<CeilingConsumerLink>>(StringComparer.Ordinal), 0);
        }

        var plans = new List<(string Hash, string Database, DateTime Seen, string Xml)>();
        await using (var command = postgres.CreateCommand(CeilingsNewestPlansSql))
        {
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
                if (string.IsNullOrEmpty(xml) || !links.ContainsKey(reader.GetString(0)))
                {
                    continue;
                }

                plans.Add((reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), xml));
            }
        }

        /* The parse runs after the reader closes, off the store. */
        var endUtc = DateTime.SpecifyKind(end, DateTimeKind.Utc);
        foreach (var (hash, database, seen, xml) in plans)
        {
            withPlan.Add(hash);
            if (CostliestRequest(xml, cancellationToken) is not { } index)
            {
                continue;
            }

            var hoursBack = (int)Math.Floor((endUtc - seen).TotalHours) + 1;
            links[hash].Add(new CeilingConsumerLink(MissingIndexLinkSource, database, null, seen, hoursBack, index));
        }

        return new(
            links.ToDictionary(p => p.Key, p => (IReadOnlyList<CeilingConsumerLink>)p.Value, StringComparer.Ordinal),
            hashes.Count(h => !withPlan.Contains(h)));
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
