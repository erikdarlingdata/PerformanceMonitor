/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One (cacheobjtype, objtype) group at the latest plan-cache snapshot. <c>OptimizeForAdHocOn</c> is the server's setting, the same on
/// each row, null when it is not stored.</summary>
public sealed record PlanCacheGroupRow(
    DateTime CollectionTime, string CacheObjType, string ObjType, int TotalPlans, int TotalSizeMb,
    int SingleUsePlans, int SingleUseSizeMb, int MultiUsePlans, int MultiUseSizeMb, decimal AvgUseCount,
    bool? OptimizeForAdHocOn = null);

/// <summary>
/// The plan-cache composition read shared by the web's <c>get_plan_cache_bloat</c> endpoint (the MCP tool) and the Viewer's Plan Cache by
/// Type grid (#6388).
/// </summary>
public static class DarlingPlanCacheBloatReader
{
    /// <summary>
    /// Every (cacheobjtype, objtype) group at the latest collection in the window, ordered by cache size. The group cardinality is small, so
    /// the read is uncapped and the tool sums it for the exact summary strip. $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string Sql = """
        WITH latest AS
        (
            SELECT MAX(collection_time) AS mx
            FROM v_plan_cache_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        )
        SELECT
            collection_time,
            cacheobjtype,
            objtype,
            total_plans,
            total_size_mb,
            single_use_plans,
            single_use_size_mb,
            multi_use_plans,
            multi_use_size_mb,
            avg_use_count,
            (SELECT c.value_in_use FROM server_config AS c WHERE c.server_id = $1 AND c.capture_time <= $3 AND c.configuration_name = 'optimize for ad hoc workloads' ORDER BY c.capture_time DESC LIMIT 1) AS optimize_for_ad_hoc
        FROM v_plan_cache_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT mx FROM latest)
        ORDER BY total_size_mb DESC, total_plans DESC
        """;

    public static async Task<List<PlanCacheGroupRow>> GetAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var rows = new List<PlanCacheGroupRow>();
        await using var command = postgres.CreateCommand(Sql);
        command.CommandTimeout = commandTimeoutSeconds;
        StoreReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PlanCacheGroupRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
                reader.IsDBNull(9) ? 0m : reader.GetDecimal(9),
                reader.IsDBNull(10) ? null : Convert.ToInt64(reader.GetValue(10), System.Globalization.CultureInfo.InvariantCulture) != 0));
        }

        return rows;
    }
}
