/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite.Services;

/// <summary>The DuckDB read behind the forced-plan-failure alert (#2157), kept shape-for-shape with Darling's Postgres query
/// so the two apps agree on what counts as a new failure.</summary>
public sealed partial class LocalDataService
{
    /// <summary>How far back <see cref="ForcePlanFailuresSql"/> looks for a plan's two most recent
    /// collections. Bound as a parameter rather than written into the SQL — see that query's remarks.</summary>
    internal static readonly TimeSpan ForcePlanFailureWindow = TimeSpan.FromHours(2);

    /// <summary>
    /// Forced plans whose failure counter ROSE between the two most recent collections that carried the plan. $1 server_id.
    ///
    /// <para>query_store_stats holds one row per plan per interval per collection, with the forcing columns repeated, so each
    /// (plan, collection_time) collapses to one value with MAX first. The two-hour window bounds the scan.</para>
    ///
    /// <para>The <c>&gt;</c> makes this a delta read: equal or LOWER counters (an unforce/re-force reset) are silence.</para>
    ///
    /// <para>The window start is BOUND as <c>$2</c>, not <c>now() - INTERVAL '2 hours'</c>: <c>collection_time</c> is a naive-UTC
    /// <c>TIMESTAMP</c> and <c>now()</c> is <c>TIMESTAMP WITH TIME ZONE</c>, so the comparison resolves in the host's TimeZone and
    /// the window widens west of UTC and narrows to nothing east of it. Darling's twin binds it too.</para>
    ///
    /// <para>The newer sighting's <c>collection_time</c> is <c>observed_at</c>, second to last (#3579): the alert engine fires once
    /// per collection, not once per cooldown. Appended so the seven bound ordinals do not move. Darling's twin has the same column
    /// at the same position.</para>
    /// </summary>
    /* The ninth column, prior_observed_at, exists for text parity with Darling (#4659), where it lets a pass
       reuse its previous answer. Lite does not read it. */
    public const string ForcePlanFailuresSql = @"
WITH per_collection AS (
    SELECT
        qs.database_name,
        qs.query_id,
        qs.plan_id,
        qs.collection_time,
        MAX(COALESCE(qs.force_failure_count, 0)) AS failures,
        MAX(CASE WHEN qs.is_forced_plan THEN 1 ELSE 0 END) AS forced,
        MAX(COALESCE(qs.plan_forcing_type, '')) AS forcing_type,
        MAX(COALESCE(qs.last_force_failure_reason, '')) AS reason
    FROM v_query_store_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.collection_time > $2
    GROUP BY qs.database_name, qs.query_id, qs.plan_id, qs.collection_time
),
ranked AS (
    SELECT
        pc.*,
        ROW_NUMBER() OVER (PARTITION BY pc.database_name, pc.query_id, pc.plan_id ORDER BY pc.collection_time DESC) AS rn
    FROM per_collection AS pc
)
SELECT
    n.database_name,
    n.query_id,
    n.plan_id,
    n.forcing_type,
    n.reason,
    n.failures - p.failures AS failure_delta,
    n.failures AS total_failures,
    n.collection_time AS observed_at,
    p.collection_time AS prior_observed_at
FROM ranked AS n
JOIN ranked AS p
  ON  p.database_name = n.database_name
  AND p.query_id = n.query_id
  AND p.plan_id = n.plan_id
  AND p.rn = 2
WHERE n.rn = 1
AND   n.forced = 1
AND   n.failures > p.failures
ORDER BY n.database_name, n.query_id, n.plan_id";

    private ArchiveReadLimiter _archiveReadLimiter = ArchiveReadLimiter.Shared;

    /// <summary>Test seam (#5377): replaces the process-wide archive-read limiter for this service.</summary>
    internal ArchiveReadLimiter ArchiveReadLimiterForTests { set => _archiveReadLimiter = value; }

    /// <summary>
    /// Test seam (#5377): called with <c>"limiter"</c> once the forced-plan read holds its slot and
    /// <c>"readlock"</c> once it also holds the database read lock. Production leaves it null.
    /// </summary>
    internal Action<string>? ArchiveReadStepForTests { get; set; }

    /// <summary>The same text over the hot table alone, for a window the Parquet archive holds nothing from (#7256).</summary>
    private static readonly string ForcePlanFailuresHotOnlySql = ForcePlanFailuresSql.Replace("v_query_store_stats", PerformanceMonitorLite.Database.LiteTextDimensions.HotSource("query_store_stats"), StringComparison.Ordinal);

    /// <summary>Runs <see cref="ForcePlanFailuresSql"/> for one server. It scans Parquet through <c>v_query_store_stats</c>, so it
    /// takes a slot of the process-wide <see cref="ArchiveReadLimiter"/> FIRST and the read lock after it
    /// (<see cref="OpenConnectionAsync(ReadPhaseTimer?, CancellationToken, string?, string?)"/>), then gives the lock back first (#5377).
    /// A cancelled wait takes and releases nothing.
    ///
    /// <para>The archive's newest row is usually days older than the two-hour window, so the read asks
    /// <see cref="ReadWindowSkippingEmptyArchiveAsync{T}"/> first and, when the archive has nothing in the window, reads the hot
    /// table alone: no slot, no Parquet file opened (#7256).</para>
    /// </summary>
    public async Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(int serverId, CancellationToken cancellationToken = default)
    {
        using var _q = TimeQuery("GetForcePlanFailuresAsync", "v_query_store_stats forced plan failures");
        var windowStart = DateTime.UtcNow - ForcePlanFailureWindow;
        return await ReadWindowSkippingEmptyArchiveAsync("query_store_stats", "collection_time", windowStart,
            view => view != "v_query_store_stats"
                ? ReadForcePlanFailuresAsync(ForcePlanFailuresHotOnlySql, serverId, windowStart, takeArchiveSlot: false, cancellationToken)
                : ReadForcePlanFailuresAsync(ForcePlanFailuresSql, serverId, windowStart, takeArchiveSlot: true, cancellationToken),
            cancellationToken);
    }

    private async Task<List<ForcePlanFailureInfo>> ReadForcePlanFailuresAsync(
        string sql, int serverId, DateTime windowStart, bool takeArchiveSlot, CancellationToken cancellationToken)
    {
        using var slot = takeArchiveSlot ? await WaitForArchiveSlotAsync(Helpers.QueryExecutionContext.CurrentPhases, cancellationToken) : null;
        if (takeArchiveSlot) ArchiveReadStepForTests?.Invoke("limiter");
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken, holderMember: nameof(GetForcePlanFailuresAsync));
        if (takeArchiveSlot) ArchiveReadStepForTests?.Invoke("readlock");
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = windowStart });

        var items = new List<ForcePlanFailureInfo>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ForcePlanFailureInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryId = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                PlanId = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                ForcingType = reader.IsDBNull(3) ? "" : reader.GetString(3),
                FailureReason = reader.IsDBNull(4) ? "" : reader.GetString(4),
                FailureDelta = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TotalFailures = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                /* #3579: a naive-UTC TIMESTAMP read back Kind-Unspecified, stamped Utc because that is what it
                   is. The engine compares one plan's stamps only with each other. */
                ObservedAtUtc = reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)
            });
        }

        return items;
    }
}
