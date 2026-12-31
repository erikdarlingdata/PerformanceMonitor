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
/// Reads what is holding back the xmin horizon (<c>pg_xmin_horizon</c>), by cause.
/// </summary>
public static class DarlingPgXminReader
{
    public sealed record PgXminRow(
        string Source,
        DateTime MeasuredAt,
        long XminAge,
        string? Holder,
        string? Detail,
        bool IsWinner,
        long PeakXminAge,
        long SamplesAsWinner,
        long Samples,
        bool IsCurrent = true,
        DateTime? LatestCaptureAt = null,
        long? HolderPeakXminAge = null,
        string? PeakHolder = null,
        DateTime? PeakMeasuredAt = null)
    {
        /// <summary>The window's peak was set by another holder than the one the row names (#13453).</summary>
        public bool PeakIsAnotherHolders => HolderPeakXminAge is { } own && own < PeakXminAge;
    }

    /// <summary>
    /// The current holder per source with its behaviour across the window, which separates a chronic holder from a transient one.
    /// Both branches read the same window, so the join cannot drop a row.
    /// <para>#7878: a source whose newest row is not from the collector's newest run has cleared (no holder stores no row), so
    /// <c>is_current</c> is false and <c>latest_capture_at</c> is when the collector last looked (<see cref="PgCurrentCapture"/>).</para>
    /// <para>#13453: <c>peak_xmin_age</c> covers every holder of the source, <c>holder_peak_xmin_age</c> only the named one. A tie
    /// goes to the named one.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string PgXminHorizonSql = $"""
        WITH {PgCurrentCapture.XminCte},
        latest AS (
            SELECT DISTINCT ON (source)
                source, collection_time, xmin_age, holder, detail, is_winner
            FROM pg_xmin_horizon
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY source, collection_time DESC
        ),
        window_stats AS (
            SELECT
                h.source,
                MAX(h.xmin_age) AS peak_xmin_age,
                COUNT(*) FILTER (WHERE h.is_winner) AS samples_as_winner,
                COUNT(*) AS samples,
                MAX(h.xmin_age) FILTER (WHERE h.holder IS NOT DISTINCT FROM n.holder) AS holder_peak_xmin_age,
                (ARRAY_AGG(h.holder ORDER BY h.xmin_age DESC NULLS LAST, (h.holder IS NOT DISTINCT FROM n.holder) DESC, h.collection_time DESC))[1] AS peak_holder,
                (ARRAY_AGG(h.collection_time ORDER BY h.xmin_age DESC NULLS LAST, (h.holder IS NOT DISTINCT FROM n.holder) DESC, h.collection_time DESC))[1] AS peak_measured_at
            FROM pg_xmin_horizon AS h
            JOIN latest AS n ON n.source = h.source
            WHERE h.server_id = $1
            AND   h.collection_time > $2
            AND   h.collection_time <= $3
            GROUP BY h.source
        )
        SELECT
            l.source,
            l.collection_time,
            l.xmin_age,
            l.holder,
            l.detail,
            l.is_winner,
            w.peak_xmin_age,
            w.samples_as_winner,
            w.samples,
            {PgCurrentCapture.IsCurrentSql} AS is_current,
            cw.newest_at AS latest_capture_at,
            w.holder_peak_xmin_age,
            w.peak_holder,
            w.peak_measured_at
        FROM latest AS l
        JOIN window_stats AS w ON w.source = l.source
        CROSS JOIN capture_window AS cw
        /* #6305: a latest row at age 0 is not a holder. The collector stores only the OLDEST holder per source,
           so its newest row at age 0 means nothing in that source was holding the horizon back then. Rows
           stored by an older build carry the monitor's own collecting session at age 0 and read here as a
           holder with the "old snapshot / idle in transaction" remedy. */
        WHERE l.xmin_age > 0
        ORDER BY l.xmin_age DESC
        """;

    /// <summary>
    /// How many times the xmin collector CAPTURED in the window, the denominator for a source's share of wins (#3541 A12, contract rule 5).
    /// <para><see cref="PgXminHorizonSql"/>'s <c>samples</c> counts a source's OWN rows, written only when something holds the horizon, so
    /// the denominator counts every time the collector LOOKED, from <c>collection_log</c>, zero-row runs included. ERROR / ABANDONED / PERMISSIONS / YIELDED
    /// runs are excluded: a cycle that did not look is no evidence the horizon was clear.</para>
    /// <para>Same denominator as <c>DarlingPostgresAlertReadAdapter.XminSql</c>'s <c>captures</c> CTE (#3537), pinned equal by
    /// DarlingPgXminReaderTests. A separate statement because it is a window fact, not a <see cref="PgXminRow"/> fact. A failed log write
    /// can skip a row, so the count may UNDERCOUNT, and the payload says so rather than clamping the share.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string XminCapturesInWindowSql = """
        SELECT COUNT(*) AS captures_in_window
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'pg_xmin_horizon'
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   status = 'SUCCESS'
        """;

    /// <summary>Runs <see cref="XminCapturesInWindowSql"/>.</summary>
    public static async Task<long> GetXminCapturesInWindowAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(XminCapturesInWindowSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the bind, for the reason GetPgXminHorizonAsync states. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is long count ? count : Convert.ToInt64(value);
    }

    /// <param name="includeCleared">False (the default) drops the sources that cleared since the collector's newest run, so a
    /// grid shows only holders that are still there. The MCP tool passes true to report them as cleared.</param>
    public static async Task<List<PgXminRow>> GetPgXminHorizonAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        bool includeCleared = false, CancellationToken cancellationToken = default)
    {
        var rows = new List<PgXminRow>();
        await using var command = postgres.CreateCommand(PgXminHorizonSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then resolves the comparison against these naive
           timestamp columns by converting THEM at the store session's TimeZone - east of UTC every fresh
           row falls out of the window and the read silently returns nothing. Hidden by UTC-hosted test
           stores; found by the round-2 review. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var isCurrent = reader.IsDBNull(9) || reader.GetBoolean(9);
            if (!isCurrent && !includeCleared)
            {
                continue;
            }

            rows.Add(new PgXminRow(
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                !reader.IsDBNull(5) && reader.GetBoolean(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                isCurrent,
                reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                reader.IsDBNull(11) ? null : reader.GetInt64(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.IsDBNull(13) ? null : reader.GetDateTime(13)));
        }

        return rows;
    }
}
