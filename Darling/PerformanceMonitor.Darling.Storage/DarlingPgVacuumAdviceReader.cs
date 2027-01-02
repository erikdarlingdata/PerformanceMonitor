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
/// #12362 part A: the two reads the vacuum recommendations of <c>get_pg_autovacuum_health</c> need beyond the page's own rows. No new table: both read
/// collectors the store already has (<c>pg_autovacuum_stats</c> and <c>pg_autovacuum_workers</c>).
/// </summary>
public static class DarlingPgVacuumAdviceReader
{
    /// <summary>One table's window, newest sample beside the count of samples above its own trigger.</summary>
    public sealed record TableWindowRow(
        string? DatabaseName, string? SchemaName, string? TableName, long LiveTuples, long DeadTuples, long VacuumThreshold,
        long InsertsSinceVacuum, long InsertVacuumThreshold, int Samples, int BehindSamples, bool AutovacuumDisabled,
        DateTime? BehindSinceUtc);

    /// <summary>A database's longest open transaction that held an xid or xmin at the newest capture of the sessions.</summary>
    public sealed record OpenTransactionRow(
        string DatabaseName, int Pid, string? ApplicationName, string? State, long DurationMs, DateTime StartedAtUtc);

    /// <summary>One table's vacuum progress samples, and how many were in an index phase.</summary>
    public sealed record IndexPhaseRow(string? DatabaseName, string? Relation, int Samples, int IndexPhaseSamples);

    /// <summary>
    /// The tables that fell behind: dead tuples above the sample's own <c>vacuum_threshold</c> (from the table's reloptions when set) in at
    /// least <c>$4</c> samples, with at least <c>$5</c> live rows at the newest sample, worst dead-to-trigger ratio first, at most <c>$6</c>.
    /// The collector stores a table only while it has pending work, so the sample count is the captures that found work.
    /// <c>behind_since</c> is the first sample of the newest run above the trigger, NULL when that run has fewer than <c>$4</c>. A sample at or
    /// under the trigger ends a run, and so does a capture that read the table's database and holds no row for the table. A missed capture does not.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC, start exclusive).
    /// </summary>
    public const string TablesSql = $"""
        WITH stored AS MATERIALIZED (
            SELECT database_name, schema_name, table_name, collection_time, is_partitioned_parent,
                   live_tuples, dead_tuples, vacuum_threshold, inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled
            FROM pg_autovacuum_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        captures AS (
            SELECT database_name, collection_time,
                   row_number() OVER (PARTITION BY database_name ORDER BY collection_time DESC) AS newest_capture
            FROM stored
            GROUP BY database_name, collection_time
        ),
        s AS (
            SELECT database_name, schema_name, table_name, collection_time,
                   live_tuples, dead_tuples, vacuum_threshold, inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled,
                   count(*) OVER w AS samples,
                   count(*) FILTER (WHERE vacuum_threshold > 0 AND dead_tuples > vacuum_threshold) OVER w AS behind_samples,
                   max(collection_time) FILTER (WHERE (vacuum_threshold > 0 AND dead_tuples > vacuum_threshold) IS NOT TRUE) OVER w AS last_not_behind,
                   row_number() OVER (PARTITION BY database_name, schema_name, table_name ORDER BY collection_time DESC) AS newest,
                   newest_capture
            FROM stored
            LEFT JOIN captures USING (database_name, collection_time)
            WHERE is_partitioned_parent IS NOT TRUE
            WINDOW w AS (PARTITION BY database_name, schema_name, table_name)
        ),
        marked AS (
            /* The two numbers are equal only while the table is in every newer capture of its database. */
            SELECT s.*,
                   newest = newest_capture
                   AND collection_time > GREATEST(last_not_behind, {PgCurrentCapture.AutovacuumLastEmptyRun}, '-infinity'::timestamp) AS in_newest_run
            FROM s
        ),
        runs AS (
            SELECT m.*,
                   CASE WHEN count(*) FILTER (WHERE in_newest_run) OVER t >= $4
                        THEN min(collection_time) FILTER (WHERE in_newest_run) OVER t
                   END AS behind_since
            FROM marked AS m
            WINDOW t AS (PARTITION BY database_name, schema_name, table_name)
        )
        SELECT database_name, schema_name, table_name, live_tuples, dead_tuples, vacuum_threshold,
               inserts_since_vacuum, insert_vacuum_threshold, samples::int, behind_samples::int, COALESCE(autovacuum_disabled, false),
               behind_since
        FROM runs
        WHERE newest = 1
        AND   behind_samples >= $4
        AND   live_tuples >= $5
        ORDER BY dead_tuples::numeric / NULLIF(vacuum_threshold, 0) DESC NULLS LAST, database_name, schema_name, table_name
        LIMIT $6
        """;

    /// <summary>
    /// Per table, the vacuum progress samples (workers that are not analyzing) and those in "vacuuming indexes" or "cleaning up indexes". A sample taken
    /// by a login that could not see other backends is not read. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC, start exclusive).
    /// </summary>
    public const string IndexPhaseSql = """
        SELECT datname, relation, count(*)::int AS samples,
               count(*) FILTER (WHERE phase IN ('vacuuming indexes', 'cleaning up indexes'))::int AS index_phase_samples
        FROM pg_autovacuum_workers
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   pid IS NOT NULL
        AND   is_analyze IS NOT TRUE
        AND   readable IS DISTINCT FROM false
        AND   relation IS NOT NULL
        GROUP BY datname, relation
        """;

    /// <summary>
    /// Per database, the longest open transaction that held an xid or xmin (<c>horizon_age &gt;= 0</c>), from the newest capture in the last
    /// 600 seconds of the window. One sample dates the whole transaction, so two transactions are never joined. Every state counts: a long SELECT
    /// keeps rows too. A capture stores only sessions worth a row, and a later run without one leaves only its zero-row SUCCESS in
    /// <c>collection_log</c>: then every sampled transaction has ended.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC, start exclusive).
    /// </summary>
    public const string OpenTransactionsSql = """
        WITH newest AS (
            SELECT max(collection_time) AS latest_capture
            FROM pg_session_states
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time >= $3::timestamp - interval '600 seconds'
            AND   collection_time <= $3
        )
        SELECT DISTINCT ON (s.database_name)
               s.database_name, s.application_name, s.state, s.xact_duration_ms,
               s.collection_time - s.xact_duration_ms * interval '1 millisecond' AS xact_started_at, s.pid
        FROM newest AS n
        JOIN pg_session_states AS s
          ON  s.server_id = $1
          AND s.collection_time = n.latest_capture
        WHERE s.horizon_age >= 0
        AND   s.xact_duration_ms >= 0
        AND   s.database_name IS NOT NULL
        AND   s.pid IS NOT NULL
        AND   s.state_is_redacted IS NOT TRUE
        AND   NOT EXISTS (
            SELECT 1
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_session_states'
            AND   l.status = 'SUCCESS'
            AND   l.rows_collected = 0
            AND   l.collection_time > n.latest_capture
            AND   l.collection_time <= $3)
        ORDER BY s.database_name, xact_started_at, s.pid
        """;

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return command;
    }

    public static async Task<List<TableWindowRow>> ReadTablesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int minBehindSamples, long minLiveTuples, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<TableWindowRow>();
        await using var command = Command(postgres, TablesSql, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(minBehindSamples);
        command.Parameters.AddWithValue(minLiveTuples);
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TableWindowRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? -1 : reader.GetInt64(5),
                reader.IsDBNull(6) ? -1 : reader.GetInt64(6),
                reader.IsDBNull(7) ? -1 : reader.GetInt64(7),
                reader.GetInt32(8),
                reader.GetInt32(9),
                reader.GetBoolean(10),
                reader.IsDBNull(11) ? null : reader.GetDateTime(11)));
        }

        return rows;
    }

    public static async Task<List<OpenTransactionRow>> ReadOpenTransactionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<OpenTransactionRow>();
        await using var command = Command(postgres, OpenTransactionsSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new OpenTransactionRow(
                reader.GetString(0),
                reader.GetInt32(5),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3),
                reader.GetDateTime(4)));
        }

        return rows;
    }

    public static async Task<List<IndexPhaseRow>> ReadIndexPhaseAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<IndexPhaseRow>();
        await using var command = Command(postgres, IndexPhaseSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new IndexPhaseRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.GetInt32(2),
                reader.GetInt32(3)));
        }

        return rows;
    }
}
