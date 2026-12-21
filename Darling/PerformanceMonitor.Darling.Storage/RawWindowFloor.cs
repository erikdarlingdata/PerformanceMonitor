/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The raw-tier window floor probe (#4231), generalized from #2364's <c>DarlingDataReader.QueryStoreWindowFloorSql</c> to
/// <c>query_stats</c>, <c>procedure_stats</c> and <c>query_store_stats</c>. These hypertables drop raw rows at 4 days when TimescaleDB
/// rollups are armed, so a top-N read over a longer window silently serves what the raw tier still holds.
/// <para>A separate probe, because these reads rank by cost, so the returned rows' timestamps say nothing about how far back the window
/// reached. The floor belongs to the tier, not the result set.</para>
/// <para>The floor is the oldest row at or before the window's end, not bounded below, as <see cref="DataWindowFloor"/> asks for Custom
/// Views. A floor found only inside the window read a quiet start as a cut. It is one walk of the <c>(server_id, collection_time)</c>
/// index, so TimescaleDB stops at the first row. It is null when the window holds nothing (a bounded existence check). It is unfiltered
/// by database or module, so a caller's filter cannot narrow it.</para>
/// <para>It lives in Storage because the viewer's Queries grids and the MCP tools need the same SQL and the viewer does not reference the
/// service assembly (#1661, #2530).</para>
/// </summary>
public static class RawWindowFloor
{
    /// <summary>The three raw, per-collection tables this probe answers for. A closed set: a fourth table
    /// means adding a case below, never a fourth hand-copied SQL constant.</summary>
    public enum Table
    {
        QueryStats,
        ProcedureStats,
        QueryStoreStats,

        /// <summary>#9382: <c>wait_stats</c>, the table <c>get_query_store_clutter</c>'s wait arm reads, so that arm has a floor of its own.</summary>
        WaitStats
    }

    private static string TableName(Table table) => table switch
    {
        Table.QueryStats => "query_stats",
        Table.ProcedureStats => "procedure_stats",
        Table.QueryStoreStats => "query_store_stats",
        Table.WaitStats => "wait_stats",
        _ => throw new ArgumentOutOfRangeException(nameof(table), table, "unknown raw window floor table")
    };

    /// <summary>
    /// The probe SQL for <paramref name="table"/>. $1 server_id, $2/$3 window (naive UTC). The window's start bounds only the existence
    /// check, never the floor. #5449: <c>procedure_stats</c> has its own shape (<see cref="ProcedureFloorSql"/>).
    /// </summary>
    public static string FloorSql(Table table) => table == Table.ProcedureStats ? ProcedureFloorSql() : $"""
        SELECT o.t
        FROM
        (
            SELECT f.collection_time AS t
            FROM {PgSchemaGenerator.CollectSchema}.{TableName(table)} AS f
            WHERE f.server_id = $1
            AND   f.collection_time <= $3
            ORDER BY f.collection_time
            LIMIT 1
        ) AS o
        WHERE EXISTS
        (
            SELECT 1
            FROM {PgSchemaGenerator.CollectSchema}.{TableName(table)} AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
        )
        """;

    /// <summary>
    /// #5449: the <c>procedure_stats</c> probe. The table stores a row only for a procedure that did work in a cycle (or a first sighting or
    /// counter reset), so a window the collector covered with every procedure idle holds no row. A SUCCESS run of the collector in
    /// <c>collection_log</c> inside the window proves coverage, so it satisfies the existence check too (the <c>OR EXISTS</c>).
    /// <para>The floor is the earlier of the oldest row and the first run the retention cut left standing. SQL cannot read the raw tier's
    /// policy, so the cut comes from the log: G is the newest SUCCESS run with <c>rows_collected &gt; 0</c> inside the window and before the
    /// oldest row, and coverage starts after G. With no row at or before $3 the "before the oldest row" bound is infinity. With no G the
    /// floor is the oldest run. Idle runs (<c>rows_collected = 0</c>) are never a G, since they stored nothing to lose.
    /// $1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    private static string ProcedureFloorSql() => $"""
        SELECT o.t
        FROM
        (
            SELECT LEAST(
                (
                    SELECT MIN(f.collection_time)
                    FROM {PgSchemaGenerator.CollectSchema}.procedure_stats AS f
                    WHERE f.server_id = $1
                    AND   f.collection_time <= $3
                ),
                (
                    SELECT MIN(c.collection_time)
                    FROM {PgSchemaGenerator.CollectSchema}.collection_log AS c
                    WHERE c.server_id = $1
                    AND   c.collector_name = 'procedure_stats'
                    AND   c.status = 'SUCCESS'
                    AND   c.collection_time <= $3
                    AND   c.collection_time >
                    COALESCE(
                    (
                        SELECT g.collection_time
                        FROM {PgSchemaGenerator.CollectSchema}.collection_log AS g
                        WHERE g.server_id = $1
                        AND   g.collector_name = 'procedure_stats'
                        AND   g.status = 'SUCCESS'
                        AND   g.rows_collected > 0
                        AND   g.collection_time >= $2
                        AND   g.collection_time <
                        COALESCE(
                        (
                            SELECT MIN(f2.collection_time)
                            FROM {PgSchemaGenerator.CollectSchema}.procedure_stats AS f2
                            WHERE f2.server_id = $1
                            AND   f2.collection_time <= $3
                        ), 'infinity'::timestamp)
                        ORDER BY g.collection_time DESC
                        LIMIT 1
                    ), '-infinity'::timestamp)
                )
            ) AS t
        ) AS o
        WHERE EXISTS
        (
            SELECT 1
            FROM {PgSchemaGenerator.CollectSchema}.procedure_stats AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
        )
        OR EXISTS
        (
            SELECT 1
            FROM {PgSchemaGenerator.CollectSchema}.collection_log AS c
            WHERE c.server_id = $1
            AND   c.collector_name = 'procedure_stats'
            AND   c.status = 'SUCCESS'
            AND   c.collection_time > $2
            AND   c.collection_time <= $3
        )
        """;

    /// <summary>
    /// The oldest <c>collection_time</c> <paramref name="table"/> holds for <paramref name="serverId"/> at or before
    /// <paramref name="endUtc"/>, so it can sit before <paramref name="startUtc"/>. Null when the window holds nothing, which the caller
    /// reports as "nothing was read".
    /// <para>No short-window skip here (#4966): the viewer skips for a window within <see cref="DurationTrendRouting.TruncationSlack"/>
    /// ahead of this call, but Darling's MCP tools read this null as "nothing was read", so a skip here would misreport short windows.</para>
    /// </summary>
    /// <param name="commandTimeoutSeconds">The caller's deadline class: the MCP read deadline by default, the interactive one for the viewer.</param>
    public static async Task<DateTime?> GetAsync(
        NpgsqlDataSource postgres, Table table, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(FloorSql(table));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified), not the bare value: Npgsql infers timestamptz from Kind=Utc and PostgreSQL
           then zone-shifts the window against the store's NAIVE timestamp columns — the convention every other
           PostgreSQL window read here follows (DarlingPgBlockingReader, DarlingPgXminReader,
           BaselineDiscontinuityReader). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime dt ? dt : null;
    }

    /// <summary>The window actually served: the floor when it sits after the requested start, the requested start
    /// otherwise. A floor before the start means the rows reach back past the window, so the window was served
    /// whole; the served start never precedes the one asked for.</summary>
    public static DateTime EffectiveStart(DateTime? floor, DateTime requestedStartUtc) =>
        floor is DateTime f && f > requestedStartUtc ? f : requestedStartUtc;

    /// <summary>
    /// Whether the floor sits far enough past the requested start to call the window <c>window_truncated</c>, using
    /// <see cref="DurationTrendRouting.TruncationSlack"/>, the boundary get_query_store_top (#2364) and the duration-trend tiers (#2353) use.
    /// </summary>
    public static bool IsTruncated(DateTime? floor, DateTime requestedStartUtc) =>
        IsTruncated(floor, requestedStartUtc, DurationTrendRouting.TruncationSlack);

    /// <summary>#11924: <see cref="IsTruncated(DateTime?, DateTime)"/> with the slack the caller's read needs (get_query_store_regressions: one hour).</summary>
    public static bool IsTruncated(DateTime? floor, DateTime requestedStartUtc, TimeSpan slack) =>
        floor is DateTime f && f > requestedStartUtc.Add(slack);
}
