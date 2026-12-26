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

/// <summary>
/// Reads the PostgreSQL wait store (<c>pg_wait_stats</c>), the counterpart of <see cref="DarlingDataReader.WaitStatsSql"/> for an Aurora target.
/// A separate reader and MCP tool rather than a widened <c>get_wait_stats</c>: Postgres has a two-level type/event taxonomy, no signal
/// waits, and reports microseconds where SQL Server reports milliseconds.
/// </summary>
public static class DarlingPgWaitReader
{
    /// <summary>
    /// One row per wait event over the window, heaviest first. <c>WaitTimeMs</c> is converted once here from the stored microseconds
    /// (what Aurora reports).
    /// </summary>
    public sealed record PgWaitRow(
        string WaitType,
        string WaitEvent,
        long TotalWaits,
        double TotalWaitTimeMs,
        double AvgWaitTimeMs)
    {
        /// <summary>The row keeps its figures and has no share: it is not in <c>WindowTotalWaitTimeMs</c>.</summary>
        public bool IsIdleExtensionWait => PgIdleWaits.IsIdleExtensionWait(WaitType, WaitEvent);
    }

    /// <summary>
    /// One page of wait events plus the denominator their shares are taken over (#3541 A7).
    /// <para><c>WindowTotalWaitTimeMs</c> is the wait time of EVERY event in the window but the idle Extension / Extension wait
    /// (<see cref="PgIdleWaits"/>), not of the rows on the page. It is a window
    /// aggregate over the grouped result before <c>LIMIT</c>, and lives on the page because a per-row copy would invite a reader to
    /// sum it. Zero when the page is empty.</para>
    /// </summary>
    public sealed record PgWaitStatsPage(List<PgWaitRow> Rows, double WindowTotalWaitTimeMs);

    /// <summary>
    /// Aggregated from the delta columns, since summing the cumulative counters would multiply history by the snapshot count.
    /// <para>Unnamed events keep a synthetic label from their ids: a new wait type Aurora does not name is one to see.</para>
    /// <para>The <c>Extension</c>/<c>Extension</c> event ranks after every other wait (#8916): background workers sleep in it all day
    /// and this arm has no backend type, so the cap cuts it before a real wait.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row cap, a parameter so callers can ask for more than 50.</para>
    /// <para><c>window_total_wait_time_ms</c> (#3541) is a window aggregate over the grouped result, before <c>LIMIT</c>, so it
    /// sums every event but the idle Extension wait, and not only those the cap admits.</para>
    /// </summary>
    public const string PgWaitStatsSql = """
        SELECT
            COALESCE(wait_type, 'unknown_type_' || wait_type_id::text) AS wait_type,
            COALESCE(wait_event, 'unknown_event_' || wait_event_id::text) AS wait_event,
            CAST(SUM(delta_waits) AS bigint) AS total_waits,
            SUM(delta_wait_time_us) / 1000.0 AS total_wait_time_ms,
            CASE
                WHEN SUM(delta_waits) > 0
                THEN (SUM(delta_wait_time_us) / 1000.0) / SUM(delta_waits)
                ELSE 0
            END AS avg_wait_time_ms,
            /* #3541 A7: the WINDOW's total, not the page's - see the remarks. Same on every row. */
            SUM(SUM(delta_wait_time_us))
                FILTER (WHERE NOT (COALESCE(wait_type, 'unknown_type_' || wait_type_id::text) = 'Extension'
                                   AND COALESCE(wait_event, 'unknown_event_' || wait_event_id::text) = 'Extension')) OVER () / 1000.0 AS window_total_wait_time_ms
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        GROUP BY
            COALESCE(wait_type, 'unknown_type_' || wait_type_id::text),
            COALESCE(wait_event, 'unknown_event_' || wait_event_id::text)
        HAVING SUM(delta_wait_time_us) > 0
        ORDER BY (COALESCE(wait_type, 'unknown_type_' || wait_type_id::text) = 'Extension'
                  AND COALESCE(wait_event, 'unknown_event_' || wait_event_id::text) = 'Extension'),
                 SUM(delta_wait_time_us) DESC
        LIMIT $4
        """;

    /// <summary>The rows alone — the WPF Viewer's grid, which has no column for the window total.</summary>
    public static async Task<List<PgWaitRow>> GetPgWaitStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        (await GetPgWaitStatsPageAsync(postgres, serverId, startUtc, endUtc, limit, cancellationToken)).Rows;

    /// <summary>
    /// The paged read: <paramref name="limit"/> rows, heaviest first, and the whole window's wait time beside
    /// them. The MCP tool asks for <c>limit + 1</c> so it can OBSERVE truncation rather than infer it.
    /// </summary>
    public static async Task<PgWaitStatsPage> GetPgWaitStatsPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgWaitRow>();
        double windowTotalWaitTimeMs = 0;
        await using var command = postgres.CreateCommand(PgWaitStatsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then resolves the comparison against these naive
           timestamp columns by converting THEM at the store session's TimeZone - east of UTC every fresh
           row falls out of the window and the read silently returns nothing. Hidden by UTC-hosted test
           stores; found by the round-2 review. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* Identical on every row (OVER () with no partition); the last write wins with the same number. */
            windowTotalWaitTimeMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5));
            rows.Add(new PgWaitRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4))));
        }

        return new PgWaitStatsPage(rows, windowTotalWaitTimeMs);
    }
}
