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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads replication slot state (<c>pg_replication_slots</c>) — current state plus whether retained WAL
/// is still growing.
/// </summary>
public static class DarlingPgSlotReader
{
    public sealed record PgSlotRow(
        string SlotName,
        DateTime MeasuredAt,
        string? SlotType,
        string? Plugin,
        string? DatabaseName,
        bool IsActive,
        string? WalStatus,
        long RetainedWalBytes,
        long SafeWalSizeBytes,
        long XminAge,
        long CatalogXminAge,
        DateTime? InactiveSince,
        string? InvalidationReason,
        bool Conflicting,
        long FirstRetainedWalBytes,
        DateTime FirstSeenAt,
        bool IsCurrent = true,
        DateTime? LatestCaptureAt = null,
        PgSlotDecoding? Decoding = null);

    /// <summary>
    /// What one logical slot decoded over the window (#12755), differenced from <c>pg_stat_replication_slots</c>' counters.
    /// Null on <see cref="PgSlotRow"/> when the window holds no sample with counters (physical slot, PostgreSQL 13 or older, rows from
    /// before the columns). <see cref="Intervals"/> 0 means one sample only, and every byte and transaction figure is then null.
    /// </summary>
    public sealed record PgSlotDecoding(
        long Intervals,
        long CounterResets,
        long? SpillTxns,
        long? SpillCount,
        long? SpillBytes,
        long? StreamTxns,
        long? StreamCount,
        long? StreamBytes,
        long? TotalTxns,
        long? TotalBytes,
        DateTime? StatsReset);

    private static readonly string[] s_decodingCounters =
        ["spill_txns", "spill_count", "spill_bytes", "stream_txns", "stream_count", "stream_bytes", "total_txns", "total_bytes"];

    /// <summary>
    /// The window's per-slot change in the decoding counters, as the CTE <c>decoding</c>. $1 server_id, $2/$3 window (naive UTC).
    /// A moved <c>stats_reset</c> or any fallen counter is a new start: the interval takes every counter's new value whole, so no figure
    /// is negative and one share never mixes a whole value with a difference.
    /// The first sample of a series is history and adds nothing.
    /// </summary>
    private static string DecodingCtes() => $"""
        decoding_sampled AS (
            SELECT
                slot_name,
                collection_time,
                stats_reset,
                {string.Join(", ", s_decodingCounters)},
                {string.Join(", ", s_decodingCounters.Select(c => $"{c} - LAG({c}) OVER series AS raw_{c}"))},
                LAG(collection_time) OVER series IS NOT NULL AS has_previous,
                {DarlingPgTrendReader.StatsResetHereSql} AS reset_here
            FROM collect.pg_replication_slot_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            AND   total_bytes IS NOT NULL
            WINDOW series AS (PARTITION BY slot_name ORDER BY collection_time)
        ),
        decoding_marked AS (
            SELECT *, has_previous AND (reset_here OR {string.Join(" OR ", s_decodingCounters.Select(c => $"raw_{c} < 0"))}) AS restarted
            FROM decoding_sampled
        ),
        decoding AS (
            SELECT
                slot_name,
                COUNT(*) FILTER (WHERE has_previous) AS intervals,
                COUNT(*) FILTER (WHERE restarted) AS counter_resets,
                {string.Join(", ", s_decodingCounters.Select(c => $"SUM(CASE WHEN NOT has_previous THEN NULL WHEN restarted THEN {c} ELSE raw_{c} END)::bigint AS {c}"))},
                (array_agg(stats_reset ORDER BY collection_time DESC))[1] AS stats_reset
            FROM decoding_marked
            GROUP BY slot_name
        )
        """;

    /// <summary>The decoding change alone, one row per slot with counters in the window, for the analysis read.</summary>
    public static readonly string PgSlotDecodingSql = $"""
        WITH {DecodingCtes()}
        SELECT slot_name, intervals, counter_resets, {string.Join(", ", s_decodingCounters)}, stats_reset
        FROM decoding
        ORDER BY spill_bytes DESC NULLS LAST, slot_name
        """;

    /// <summary>Spilled over decoded. A transaction still open has spilled but is not yet counted as decoded, so the larger of the two is the whole.</summary>
    public static double? SpilledShare(long? spilled, long? decoded)
    {
        var whole = Math.Max(spilled ?? 0, decoded ?? 0);
        return spilled is null || whole == 0 ? null : (double)spilled.Value / whole;
    }

    /// <summary>Why a logical slot has no decoding figures, in the words every surface shows. Null for a slot with figures and for a physical slot.</summary>
    public static string? DecodingNote(string? slotType, PgSlotDecoding? decoding)
    {
        if (!string.Equals(slotType, "logical", StringComparison.Ordinal))
        {
            return null;
        }

        if (decoding is null)
        {
            return "No decoding counters in the window: PostgreSQL 13 and older do not report them, and samples stored before this collection have none.";
        }

        return decoding.Intervals == 0 ? "Only one sample with decoding counters in the window, so no change can be measured yet." : null;
    }

    /// <summary>The note for a list of slots with no logical one in it.</summary>
    public const string NoLogicalSlotNote = "No logical slot, so there is no decoding cost to report. Physical slots send WAL without decoding it.";

    /// <summary>Reads one <see cref="PgSlotDecoding"/> from the columns that start at <paramref name="first"/>.</summary>
    public static PgSlotDecoding ReadDecoding(NpgsqlDataReader reader, int first)
    {
        long? At(int offset) => reader.IsDBNull(first + offset) ? null : reader.GetInt64(first + offset);
        return new PgSlotDecoding(
            reader.GetInt64(first), reader.GetInt64(first + 1),
            At(2), At(3), At(4), At(5), At(6), At(7), At(8), At(9),
            reader.IsDBNull(first + 10) ? null : reader.GetDateTime(first + 10));
    }

    /// <summary>
    /// Latest state per slot, joined to that slot's earliest reading in the window, so retained WAL that is
    /// growing can be told from WAL that is steady.
    /// <para>#7910: a row not from the collector's newest run has <c>is_current</c> false and <c>latest_capture_at</c> set to
    /// the collector's last look (<see cref="PgCurrentCapture"/>). $1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public static readonly string PgSlotsSql = $"""
        WITH {PgCurrentCapture.SlotsCte},
        latest AS (
            SELECT DISTINCT ON (slot_name)
                slot_name, collection_time, slot_type, plugin, database_name, is_active,
                wal_status, retained_wal_bytes, safe_wal_size_bytes, xmin_age, catalog_xmin_age,
                inactive_since, invalidation_reason, conflicting
            FROM collect.pg_replication_slot_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY slot_name, collection_time DESC
        ),
        earliest AS (
            SELECT DISTINCT ON (slot_name)
                slot_name,
                retained_wal_bytes AS first_retained_wal_bytes,
                collection_time AS first_seen_at
            FROM collect.pg_replication_slot_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            ORDER BY slot_name, collection_time ASC
        ),
        {DecodingCtes()}
        SELECT
            l.slot_name,
            l.collection_time,
            l.slot_type,
            l.plugin,
            l.database_name,
            l.is_active,
            l.wal_status,
            l.retained_wal_bytes,
            l.safe_wal_size_bytes,
            l.xmin_age,
            l.catalog_xmin_age,
            l.inactive_since,
            l.invalidation_reason,
            l.conflicting,
            e.first_retained_wal_bytes,
            e.first_seen_at,
            {PgCurrentCapture.IsCurrentSql} AS is_current,
            cw.newest_at AS latest_capture_at,
            d.intervals,
            d.counter_resets,
            {string.Join(", ", s_decodingCounters.Select(c => "d." + c))},
            d.stats_reset
        FROM latest AS l
        JOIN earliest AS e ON e.slot_name = l.slot_name
        LEFT JOIN decoding AS d ON d.slot_name = l.slot_name
        CROSS JOIN capture_window AS cw
        ORDER BY l.retained_wal_bytes DESC
        """;

    /// <param name="includeCleared">False (the default) drops the slots absent from the collector's newest run, which were
    /// dropped. The MCP tool passes true so it can name them.</param>
    public static async Task<List<PgSlotRow>> GetPgSlotsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        bool includeCleared = false, CancellationToken cancellationToken = default)
    {
        var rows = new List<PgSlotRow>();
        await using var command = postgres.CreateCommand(PgSlotsSql);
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
            var isCurrent = reader.IsDBNull(16) || reader.GetBoolean(16);
            if (!isCurrent && !includeCleared)
            {
                continue;
            }

            rows.Add(new PgSlotRow(
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                !reader.IsDBNull(5) && reader.GetBoolean(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? -1 : reader.GetInt64(7),
                reader.IsDBNull(8) ? -1 : reader.GetInt64(8),
                reader.IsDBNull(9) ? -1 : reader.GetInt64(9),
                reader.IsDBNull(10) ? -1 : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                !reader.IsDBNull(13) && reader.GetBoolean(13),
                reader.IsDBNull(14) ? -1 : reader.GetInt64(14),
                reader.GetDateTime(15),
                isCurrent,
                reader.IsDBNull(17) ? null : reader.GetDateTime(17),
                reader.IsDBNull(18) ? null : ReadDecoding(reader, 18)));
        }

        return rows;
    }
}
