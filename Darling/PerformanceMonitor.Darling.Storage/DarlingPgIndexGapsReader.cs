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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12137: reads the stored index gaps (<c>pg_index_gaps</c>) for <c>get_pg_index_gaps</c>: the findings of the SERVER's newest capture in the window, with the newest scan counts the
/// <c>pg_index_usage_stats</c> collector holds in the same window for the redundant index and the index that covers it, so the read can say whether either one is used.
/// </summary>
public static class DarlingPgIndexGapsReader
{
    /// <param name="Scans">idx_scan of the redundant index, null when the usage collector has no row for it in the window (it skips an index under 64 kB).</param>
    /// <param name="CoveringScans">idx_scan of the covering index, null on the same condition.</param>
    /// <param name="StatsReset">When the redundant index's database last reset its statistics, so a count of 0 can be judged.</param>
    public sealed record PgIndexGapRow(
        string? DatabaseName, string? SchemaName, string? TableName, string? Kind,
        string? IndexName, string? CoveringIndexName, string? IndexColumns, string? CoveringColumns,
        string? ConstraintName, string? ReferencedSchema, string? ReferencedTable,
        long? IndexBytes, long? CoveringBytes, long? TableBytes,
        bool? IndexIsUnique, bool? IndexBacksConstraint, bool? Droppable,
        DateTime CapturedAt, long? Scans, DateTime? LastScan, long? CoveringScans, DateTime? CoveringLastScan, DateTime? StatsReset,
        bool? IsPartitioned = null);

    /* The newest capture of the SERVER in the window is one collection time for every database of a run, so a database dropped or left out of collection, and an index that was dropped
       since, is not reported from an older run for the rest of the window (the same rule as the sequence read, #12118). The usage CTE takes the newest usage row per index in the window
       with one indexed range scan, then joins the few finding rows to it. $1 server_id, $2 window start, $3 window end, $4 database name or NULL for all, $5 kind or NULL for all.
       A clean run stores no row, so the newest row alone cannot say the run after it fixed everything (#12137 review): the collector's own newest clean run in the window (SUCCESS with no note,
       the test CleanRunInWindowSql applies) drops every row stamped before that run started. Rows are stamped when the run starts and the log row when it ends, so the run's start is the log
       time minus duration_ms (the sum of its fetch and storage phases, more than the run's own overhead), less 10 minutes: a run that stores rows and then logs SUCCESS keeps its own rows,
       and the previous run is a day earlier. A newer run that did not log a clean SUCCESS (a note, an error) keeps its rows as before. No clean run logged in the window leaves the newest row in charge. */
    public const string GapsSql = """
        WITH ran AS (
            SELECT collection_time AS t, make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS took
            FROM collection_log
            WHERE server_id = $1 AND collector_name = 'pg_index_gaps' AND status = 'SUCCESS' AND (error_message IS NULL OR error_message = '')
            AND   collection_time > $2 AND collection_time <= $3
            ORDER BY collection_time DESC
            LIMIT 1
        ),
        latest AS (
            SELECT max(g.collection_time) AS t
            FROM pg_index_gaps AS g
            LEFT JOIN ran AS r ON true
            WHERE g.server_id = $1 AND g.collection_time > $2 AND g.collection_time <= $3
            AND   (r.t IS NULL OR g.collection_time > r.t - r.took - interval '10 minutes')
        ),
        usage AS (
            SELECT DISTINCT ON (database_name, schema_name, table_name, index_name)
                   database_name, schema_name, table_name, index_name, index_scans, last_scan, stats_reset
            FROM pg_index_usage_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
            AND   ($4::text IS NULL OR database_name = $4)
            ORDER BY database_name, schema_name, table_name, index_name, collection_time DESC
        )
        SELECT g.database_name, g.schema_name, g.table_name, g.kind, g.index_name, g.covering_index_name, g.index_columns, g.covering_columns,
               g.constraint_name, g.referenced_schema, g.referenced_table, g.index_bytes, g.covering_bytes, g.table_bytes,
               g.index_is_unique, g.index_backs_constraint, g.droppable, g.collection_time,
               u.index_scans, u.last_scan, c.index_scans, c.last_scan, u.stats_reset, g.is_partitioned
        FROM pg_index_gaps AS g
        JOIN latest AS l ON g.collection_time = l.t
        LEFT JOIN usage AS u
          ON  u.database_name = g.database_name AND u.schema_name = g.schema_name AND u.table_name = g.table_name AND u.index_name = g.index_name
        LEFT JOIN usage AS c
          ON  c.database_name = g.database_name AND c.schema_name = g.schema_name AND c.table_name = g.table_name AND c.index_name = g.covering_index_name
        WHERE g.server_id = $1
        AND   ($4::text IS NULL OR g.database_name = $4)
        AND   ($5::text IS NULL OR g.kind = $5)
        ORDER BY g.database_name, g.schema_name, g.table_name, g.kind, g.index_name, g.constraint_name
        """;

    public static async Task<List<PgIndexGapRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName, string? kind,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgIndexGapRow>();
        await using var command = postgres.CreateCommand(GapsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)kind ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);
            rows.Add(new PgIndexGapRow(
                S(0), S(1), S(2), S(3), S(4), S(5), S(6), S(7), S(8), S(9), S(10),
                L(11), L(12), L(13), B(14), B(15), B(16),
                DateTime.SpecifyKind(reader.GetDateTime(17), DateTimeKind.Utc),
                L(18), T(19), L(20), T(21), T(22), B(23)));
        }

        return rows;
    }

    /// <summary>A name as a PostgreSQL identifier, quoted when it is not plain lowercase, so a suggested statement runs as written.</summary>
    public static string QuoteIdentifier(string? name)
    {
        var n = name ?? "";
        var plain = n.Length > 0 && (char.IsAsciiLetterLower(n[0]) || n[0] == '_') && n.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_');
        return plain ? n : "\"" + n.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }

    /// <summary>PostgreSQL refuses index DDL on a standby, and a standby's own catalogs list the indexes of its primary.</summary>
    public const string ReplicaNote = "This server is a read replica, so create or drop an index on its primary.";

    /// <summary><see cref="ReplicaNote"/> when the stored role of the server says read replica, else null.</summary>
    public static async Task<string?> ReadReplicaNoteAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand("SELECT s.is_in_recovery FROM servers AS s WHERE s.server_id = $1");
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is true ? ReplicaNote : null;
    }

    /// <summary>
    /// The statement a DBA could run for a finding: <c>CREATE INDEX CONCURRENTLY</c> on the foreign key columns, or <c>DROP INDEX CONCURRENTLY</c>
    /// for an index marked droppable. PostgreSQL refuses CONCURRENTLY on a partitioned table's index (#12137). Null for an index that backs a
    /// constraint or is the replica identity. Never run by Darling.
    /// </summary>
    public static string? FixStatement(PgIndexGapRow r)
    {
        var concurrently = r.IsPartitioned == true ? "" : "CONCURRENTLY ";
        return r.Kind == PgIndexGapsCollector.KindForeignKey
            ? $"CREATE INDEX {concurrently}ON {QuoteIdentifier(r.SchemaName)}.{QuoteIdentifier(r.TableName)} ({r.IndexColumns});"
            : r.Droppable == true ? $"DROP INDEX {concurrently}{QuoteIdentifier(r.SchemaName)}.{QuoteIdentifier(r.IndexName)};" : null;
    }
}
