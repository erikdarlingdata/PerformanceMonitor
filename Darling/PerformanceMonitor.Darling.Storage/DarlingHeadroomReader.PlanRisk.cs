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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The newest stored plan of one query hash at or before as_of (#10535). <paramref name="Xml"/> is null when none was read, and
/// <paramref name="TooLarge"/> then says a row at or before as_of was not stored for its size.</summary>
public sealed record PlanRiskStoredPlan(string QueryHash, string? Xml, string? DatabaseName, bool FromBacklog, bool TooLarge);

/// <summary>One query hash's spilling query_stats rows in the spill reach (#10535).</summary>
public sealed record PlanRiskSpill(string QueryHash, long Executions, DateTime LastSpillUtc);

public static partial class DarlingHeadroomReader
{
    /// <summary>The most plan-risk candidates the section reads, the ceilings display count.</summary>
    public const int PlanRiskCandidates = 10;

    /// <summary>
    /// The newest stored plan of each query hash in $2 collected at or before $3, one index read per hash on
    /// idx_query_stats_server_hash_time. v_query_stats carries the inline text or the plan dimension's gzip bytes, and the C# side resolves
    /// text-else-gz (<see cref="PayloadDimensions.ResolveContent"/>). query_hash is text, so $2 is text[].
    /// </summary>
    internal const string PlanRiskPlansSql = @"
SELECT h.query_hash, p.query_plan_xml, p.query_plan_gz, p.database_name
FROM unnest($2::text[]) AS h(query_hash)
CROSS JOIN LATERAL (
    SELECT v.query_plan_xml, v.query_plan_gz, v.database_name
    FROM v_query_stats AS v
    WHERE v.server_id = $1
    AND   v.query_hash = h.query_hash
    AND   v.collection_time <= $3
    AND   (v.query_plan_xml IS NOT NULL OR v.query_plan_gz IS NOT NULL)
    ORDER BY v.collection_time DESC
    LIMIT 1
) AS p";

    /// <summary>
    /// For each hash in $2 the plan read missed: the newest oversized backlog copy captured at or before $3, and whether a query_stats row at
    /// or before $3 was not stored for its size (query_plan_xml_bytes over $4, the capture cap).
    /// </summary>
    internal const string PlanRiskBacklogSql = @"
SELECT
    h.query_hash,
    b.plan_xml,
    b.database_name,
    EXISTS (
        SELECT 1
        FROM collect.query_stats AS s
        WHERE s.server_id = $1
        AND   s.query_hash = h.query_hash
        AND   s.collection_time <= $3
        AND   s.query_plan_xml_bytes > $4
    ) AS too_large
FROM unnest($2::text[]) AS h(query_hash)
LEFT JOIN LATERAL (
    SELECT o.plan_xml, o.database_name
    FROM collect.oversized_plan_backlog AS o
    WHERE o.server_id = $1
    AND   o.collector_name = 'query_stats'
    AND   o.query_hash = h.query_hash
    AND   o.plan_xml IS NOT NULL
    AND   o.captured_at <= $3
    ORDER BY o.captured_at DESC
    LIMIT 1
) AS b ON true";

    /// <summary>
    /// The spilling rows of each hash in $2 inside [$3, $4], by the rule QUERY_SPILLS counts a spilling query by (as
    /// <see cref="CeilingsLinksSql"/>'s spill arm): a row that ran and spilled. Executions sums those rows' delta_execution_count.
    /// </summary>
    internal const string PlanRiskSpillsSql = @"
SELECT s.query_hash, sum(s.delta_execution_count)::bigint AS executions, max(s.collection_time) AS last_spill
FROM collect.query_stats AS s
WHERE s.server_id = $1
AND   s.query_hash = ANY($2::text[])
AND   s.collection_time >= $3
AND   s.collection_time <= $4
AND   s.delta_execution_count > 0
AND   s.delta_spills > 0
GROUP BY s.query_hash";

    /// <summary>The highest max_grant_kb on the server's query_stats rows in ($2, $3], context only.</summary>
    internal const string PlanRiskLargestGrantSql = @"
SELECT max(s.max_grant_kb)::bigint
FROM collect.query_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time <= $3";

    /// <summary>
    /// The newest stored plan of each of <paramref name="queryHashes"/> collected at or before <paramref name="asOf"/>: the query_stats
    /// copy, else the oversized backlog copy captured by then. A hash with neither maps to a null plan, TooLarge saying whether the store
    /// skipped it for its size. Two statements at most, none per hash.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, PlanRiskStoredPlan>> ReadPlanRiskPlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<string> queryHashes, DateTime asOf, long captureCapBytes,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var plans = new Dictionary<string, PlanRiskStoredPlan>(StringComparer.Ordinal);
        if (hashes.Length == 0)
        {
            return plans;
        }

        var bound = DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified);
        await using (var command = postgres.CreateCommand(PlanRiskPlansSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
            command.Parameters.AddWithValue(bound);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                string hash = reader.GetString(0);
                string? xml = PayloadDimensions.ResolveContent(
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2));
                if (xml is not null)
                {
                    plans[hash] = new PlanRiskStoredPlan(hash, xml, reader.IsDBNull(3) ? null : reader.GetString(3), false, false);
                }
            }
        }

        var missed = hashes.Where(h => !plans.ContainsKey(h)).ToArray();
        if (missed.Length == 0)
        {
            return plans;
        }

        await using (var command = postgres.CreateCommand(PlanRiskBacklogSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, missed);
            command.Parameters.AddWithValue(bound);
            command.Parameters.AddWithValue(captureCapBytes);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                string hash = reader.GetString(0);
                string? xml = reader.IsDBNull(1) ? null : reader.GetString(1);
                plans[hash] = new PlanRiskStoredPlan(hash, xml, reader.IsDBNull(2) ? null : reader.GetString(2), xml is not null, xml is null && reader.GetBoolean(3));
            }
        }

        return plans;
    }

    /// <summary>The spilling rows of each of <paramref name="queryHashes"/> inside [<paramref name="from"/>, <paramref name="asOf"/>].</summary>
    public static async Task<IReadOnlyDictionary<string, PlanRiskSpill>> ReadPlanRiskSpillsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<string> queryHashes, DateTime from, DateTime asOf,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryHashes);
        var hashes = queryHashes.Where(h => !string.IsNullOrEmpty(h)).Distinct(StringComparer.Ordinal).ToArray();
        var spills = new Dictionary<string, PlanRiskSpill>(StringComparer.Ordinal);
        if (hashes.Length == 0)
        {
            return spills;
        }

        await using var command = postgres.CreateCommand(PlanRiskSpillsSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, hashes);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string hash = reader.GetString(0);
            spills[hash] = new PlanRiskSpill(hash, reader.IsDBNull(1) ? 0 : reader.GetInt64(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
        }

        return spills;
    }

    /// <summary>The highest max_grant_kb the server's query_stats rows hold in (<paramref name="start"/>, <paramref name="asOf"/>], null
    /// with none.</summary>
    public static async Task<long?> ReadPlanRiskLargestGrantAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(PlanRiskLargestGrantSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
        return await command.ExecuteScalarAsync(cancellationToken) is long kb ? kb : null;
    }
}
