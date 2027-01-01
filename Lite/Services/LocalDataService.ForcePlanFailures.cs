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
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>The DuckDB read behind the forced-plan-failure alert (#2157), with the same rules as Darling's Postgres query
/// so the two apps agree on what counts as a new failure.</summary>
public sealed partial class LocalDataService
{
    /// <summary>How far back <see cref="ForcePlanFailuresSql"/> looks for a rise. Bound as a parameter, see that query's
    /// remarks.</summary>
    internal static readonly TimeSpan ForcePlanFailureWindow = TimeSpan.FromHours(2);

    /// <summary>
    /// Each forced plan's newest RISE of its failure counter in the window, from <c>query_store_forced_plans</c>, which holds every
    /// forced plan whether or not it ran (#14436). $1 server_id, $2 window start.
    /// <para>An equal or lower counter and a plan's first capture in the window are no rise. A plan missing from its database's newest
    /// capture (the newest marker row, <c>plan_id</c> NULL) is no longer forced and is left out.</para>
    /// <para>The window start is BOUND: <c>collection_time</c> is naive UTC, and <c>now()</c> would resolve in the host's TimeZone.
    /// <c>observed_at</c> is the rise's own capture (#3579), so the alert engine fires once per rise.</para>
    /// </summary>
    public const string ForcePlanFailuresSql = @"
WITH captured AS (
    SELECT
        fp.database_name,
        fp.query_id,
        fp.plan_id,
        fp.collection_time,
        fp.plan_forcing_type,
        fp.last_force_failure_reason,
        fp.force_failure_count
    FROM v_query_store_forced_plans AS fp
    WHERE fp.server_id = $1
    AND   fp.collection_time > $2
),
newest_capture AS (
    SELECT
        c.database_name,
        MAX(c.collection_time) AS collection_time
    FROM captured AS c
    WHERE c.plan_id IS NULL
    GROUP BY c.database_name
),
steps AS (
    SELECT
        c.*,
        c.force_failure_count - LAG(c.force_failure_count) OVER (PARTITION BY c.database_name, c.query_id, c.plan_id ORDER BY c.collection_time) AS failure_delta
    FROM captured AS c
    WHERE c.plan_id IS NOT NULL
),
rises AS (
    SELECT
        s.*,
        ROW_NUMBER() OVER (PARTITION BY s.database_name, s.query_id, s.plan_id ORDER BY s.collection_time DESC) AS rn
    FROM steps AS s
    WHERE s.failure_delta > 0
)
SELECT
    r.database_name,
    r.query_id,
    r.plan_id,
    COALESCE(r.plan_forcing_type, '') AS forcing_type,
    COALESCE(r.last_force_failure_reason, '') AS reason,
    r.failure_delta,
    r.force_failure_count AS total_failures,
    r.collection_time AS observed_at
FROM rises AS r
WHERE r.rn = 1
AND   EXISTS
(
    SELECT
        1
    FROM newest_capture AS n
    JOIN captured AS f
      ON  f.database_name = n.database_name
      AND f.collection_time = n.collection_time
    WHERE f.database_name = r.database_name
    AND   f.query_id = r.query_id
    AND   f.plan_id = r.plan_id
)
ORDER BY r.database_name, r.query_id, r.plan_id";

    private ArchiveReadLimiter _archiveReadLimiter = ArchiveReadLimiter.Shared;

    /// <summary>Test seam (#5377): replaces the process-wide archive-read limiter for this service.</summary>
    internal ArchiveReadLimiter ArchiveReadLimiterForTests { set => _archiveReadLimiter = value; }

    /// <summary>
    /// Test seam (#5377): called with <c>"limiter"</c> once the forced-plan read holds its slot and
    /// <c>"readlock"</c> once it also holds the database read lock. Production leaves it null.
    /// </summary>
    internal Action<string>? ArchiveReadStepForTests { get; set; }

    /// <summary>Runs <see cref="ForcePlanFailuresSql"/> for one server. It scans Parquet, so it takes an
    /// <see cref="ArchiveReadLimiter"/> slot FIRST and the read lock after it
    /// (<see cref="OpenConnectionAsync(ReadPhaseTimer?, CancellationToken, string?, string?)"/>), then gives the lock back first
    /// (#5377). A cancelled wait takes and releases nothing.
    /// <para><see cref="ReadWindowOverArchiveFilesAsync{T}"/> picks what it reads: the hot table alone, with no slot and no Parquet
    /// file, when the archive ends before the window (#7256), else only the files that can hold a row of the window (#14192).</para>
    /// </summary>
    public async Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(int serverId, CancellationToken cancellationToken = default)
    {
        using var _q = TimeQuery("GetForcePlanFailuresAsync", "v_query_store_forced_plans forced plan failures");
        var windowStart = DateTime.UtcNow - ForcePlanFailureWindow;
        return await ReadWindowOverArchiveFilesAsync("query_store_forced_plans", "collection_time", windowStart,
            relation => ReadForcePlanFailuresAsync(relation, serverId, windowStart, cancellationToken), cancellationToken);
    }

    private async Task<List<ForcePlanFailureInfo>> ReadForcePlanFailuresAsync(
        string relation, int serverId, DateTime windowStart, CancellationToken cancellationToken)
    {
        var takeArchiveSlot = relation != LiteTextDimensions.HotSource("query_store_forced_plans");
        using var slot = takeArchiveSlot ? await WaitForArchiveSlotAsync(Helpers.QueryExecutionContext.CurrentPhases, cancellationToken) : null;
        if (takeArchiveSlot) ArchiveReadStepForTests?.Invoke("limiter");
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken, holderMember: nameof(GetForcePlanFailuresAsync));
        if (takeArchiveSlot) ArchiveReadStepForTests?.Invoke("readlock");
        using var command = connection.CreateCommand();
        command.CommandText = ForcePlanFailuresSql.Replace("v_query_store_forced_plans", relation, StringComparison.Ordinal);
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
