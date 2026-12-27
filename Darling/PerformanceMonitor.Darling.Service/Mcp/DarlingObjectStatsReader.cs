/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Stored reads for the index and object MCP tools (<see cref="DarlingMcpObjectStatsTools"/>), no live server hit. All read
/// the latest snapshot: resolve the newest <c>collection_time</c> first and bind it as a literal, so the planner excludes
/// the other chunks. Numeric MB columns are <c>numeric(19,2)</c>, cast to double precision.
/// </summary>
internal static class DarlingObjectStatsReader
{
    /* ─────────────────────────── result rows ─────────────────────────── */

    /// <summary>One per-index usage row with its Unused / Write-only / Active classification.</summary>
    public sealed record IndexUsageRow(
        string DatabaseName, string SchemaName, string TableName, string? IndexName, string? IndexTypeDesc,
        double ReservedMb, long TotalRows, long UserSeeks, long UserScans, long UserLookups, long TotalReads,
        long UserUpdates, DateTime? LastUserAccessUtc, string Classification);

    /// <summary>One index's locking / latch contention at the server's latest capture.
    /// <para>#3880: <c>CollectionTime</c> is the snapshot's own stamp, projected on the row statement (a second <c>MAX()</c> could
    /// stamp the NEXT capture), so <c>get_object_locking</c> can publish <c>captured_at</c>. It is first in the list as in
    /// <see cref="DatabaseSizeRow"/>.</para></summary>
    public sealed record IndexLockingRow(
        DateTime CollectionTime,
        string DatabaseName, string SchemaName, string TableName, string? IndexName, string? IndexTypeDesc,
        double ReservedMb, long TotalRows, long RowLockWaitCount, long RowLockWaitInMs, long PageLockWaitCount,
        long PageLockWaitInMs, long IndexLockPromotionCount, long PageLatchWaitInMs, long PageIoLatchWaitInMs);

    /// <summary>
    /// #5311: the four counters of one index's locking detail pane that the Locking list leaves out (row lock count, page lock count,
    /// page latch wait count, page I/O latch wait count). <c>CollectionTime</c> is first as in <see cref="IndexLockingRow"/>.
    /// </summary>
    public sealed record IndexLockingDetailRow(
        DateTime CollectionTime,
        string DatabaseName, string SchemaName, string TableName, string? IndexName,
        long RowLockCount, long PageLockCount, long PageLatchWaitCount, long PageIoLatchWaitCount);

    /// <summary>One database file's latest size snapshot. <c>TotalSizeMb</c> is null for the LOG file of an Azure SQL
    /// Database Hyperscale database (the log service): see <see cref="PerformanceMonitor.Common.HyperscaleLogSize"/>.
    /// <c>FileId</c> is null for the one row another database on an Azure SQL Database server gets, which holds
    /// that database's data size only: see <see cref="PerformanceMonitor.Common.AzureSiblingDatabaseSize"/>.</summary>
    public sealed record DatabaseSizeRow(
        DateTime CollectionTime, string DatabaseName, string? FileName, string? FileTypeDesc, double? TotalSizeMb,
        double? UsedSizeMb, double? AutoGrowthMb, double? MaxSizeMb, string? VolumeMountPoint, double? VolumeTotalMb, double? VolumeFreeMb,
        int? FileId = null, bool? IsPercentGrowth = null, double? GrowthPct = null)
    {
        /// <summary>True for the one row another database on an Azure SQL Database server gets: it holds the
        /// database's data size, and its log size is not reported.</summary>
        public bool IsAzureSiblingRow => PerformanceMonitor.Common.AzureSiblingDatabaseSize.IsSiblingRow(FileId, FileName);
    }

    /* ─────────────────────────── table / index sizes + growth ─────────────────────────── */

    /// <summary>#6388: the SQL moved to <see cref="DarlingTableSizeGrowthReader.Sql"/> so the Viewer shares it; this name stays for the pins.</summary>
    public const string ObjectSizeGrowthSql = DarlingTableSizeGrowthReader.Sql;

    public static Task<List<TableSizeGrowthRow>> GetObjectSizeGrowthAsync(
        NpgsqlDataSource postgres, int serverId, DateTime cutoff7dUtc, DateTime cutoff30dUtc, int top, CancellationToken cancellationToken = default) =>
        GetObjectSizeGrowthAsync(postgres, serverId, cutoff7dUtc, cutoff30dUtc, top, DatabaseFilter.All, cancellationToken);

    /// <summary>#5244: per-table size and growth over a SET of databases (<see cref="DatabaseFilter.All"/> = every database).
    /// #6388: the read lives in <see cref="DarlingTableSizeGrowthReader"/>; this passes the MCP read deadline.</summary>
    public static Task<List<TableSizeGrowthRow>> GetObjectSizeGrowthAsync(
        NpgsqlDataSource postgres, int serverId, DateTime cutoff7dUtc, DateTime cutoff30dUtc, int top, DatabaseFilter databases,
        CancellationToken cancellationToken = default) =>
        DarlingTableSizeGrowthReader.GetAsync(
            postgres, serverId, cutoff7dUtc, cutoff30dUtc, top, databases, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /* ─────────────────────────── index usage ─────────────────────────── */

    /// <summary>
    /// Per-index usage at the latest snapshot with the Unused / Write-only / Active classification, unused-first then largest.
    /// Counters are cumulative since restart. $1 server_id, $2 database filter (NULL = all; #5245), $3 cap, $4
    /// collection_time (#8013). The match count stops a capped result reading as complete (#2636).
    /// <para><c>last_user_access</c> is server-local, converted by <see cref="MapIndexUsageRow"/> through
    /// <see cref="ServerClock"/>, by time zone rather than newest offset (#4793, #2932). <c>GREATEST</c> runs before conversion,
    /// which differs only in the repeated fall-back hour.</para>
    /// <para>The alias has no <c>_utc</c> suffix because <c>ConsumedTimestampFrameDisciplineTests</c> reaches the field through it.</para>
    /// </summary>
    public const string IndexUsageSql = """
        SELECT
            database_name,
            schema_name,
            table_name,
            index_name,
            index_type_desc,
            CAST(reserved_mb AS double precision) AS reserved_mb,
            total_rows,
            COALESCE(user_seeks, 0) AS user_seeks,
            COALESCE(user_scans, 0) AS user_scans,
            COALESCE(user_lookups, 0) AS user_lookups,
            COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) AS total_reads,
            COALESCE(user_updates, 0) AS user_updates,
            GREATEST(last_user_seek, last_user_scan, last_user_lookup, last_user_update) AS last_user_access,
            CASE
                /* #5633 item 16: a heap or a clustered index IS the table, not a drop candidate: with no reads it is
                   'Table not read' whatever its update count, and with reads it falls through to 'Active'. */
                WHEN (index_type_desc = 'HEAP' OR index_type_desc LIKE 'CLUSTERED%')
                     AND COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0 THEN 'Table not read'
                WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
                     AND COALESCE(user_updates, 0) = 0 THEN 'Unused'
                WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
                     AND COALESCE(user_updates, 0) > 0 THEN 'Write-only'
                ELSE 'Active'
            END AS classification
        FROM v_index_object_stats
        WHERE server_id = $1
        AND   collection_time = $4
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        ORDER BY
            CASE WHEN COALESCE(user_seeks, 0) + COALESCE(user_scans, 0) + COALESCE(user_lookups, 0) = 0
                 AND index_type_desc IS DISTINCT FROM 'HEAP' AND COALESCE(index_type_desc, '') NOT LIKE 'CLUSTERED%' THEN 0 ELSE 1 END,
            reserved_mb DESC NULLS LAST,
            database_name,
            schema_name,
            table_name,
            index_name NULLS LAST
        LIMIT $3
        """;

    /// <summary>
    /// How many rows the same filter MATCHES, before the cap (#2636), so the answer can say it was truncated and by how much.
    /// <para>A second query, because COUNT(*) OVER () inside a LIMITed statement counts only what survived the LIMIT.</para>
    /// <para>$1 server_id, $2 database filter, $3 collection_time (the snapshot <see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>
    /// resolved; #8013).</para>
    /// </summary>
    public const string IndexUsageMatchCountSql = """
        SELECT count(*)
        FROM v_index_object_stats
        WHERE server_id = $1
        AND   collection_time = $3
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        """;

    /// <summary>
    /// The rows the cap allowed. <paramref name="databaseName"/> null means every database (a server-wide sweep, #2636). One name:
    /// <see cref="GetIndexUsageAsync(NpgsqlDataSource,int,int,DatabaseFilter,CancellationToken)"/> with <see cref="DatabaseFilter.One"/>.
    /// </summary>
    public static Task<List<IndexUsageRow>> GetIndexUsageAsync(
        NpgsqlDataSource postgres, int serverId, int top, string? databaseName = null, CancellationToken cancellationToken = default) =>
        GetIndexUsageAsync(postgres, serverId, top, DatabaseFilter.One(databaseName), cancellationToken);

    /// <summary>
    /// #5245: the index-usage read over a set of databases, capped after the filter. To read the match count too, resolve the
    /// capture once and pass it to the <see cref="DateTime"/> overloads of both reads, so a capture between them cannot split them.
    /// </summary>
    public static async Task<List<IndexUsageRow>> GetIndexUsageAsync(
        NpgsqlDataSource postgres, int serverId, int top, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var snapshotTime = await GetLatestIndexObjectStatsSnapshotTimeAsync(postgres, serverId, cancellationToken);
        return snapshotTime is null
            ? []
            : await GetIndexUsageAsync(postgres, serverId, top, databases, snapshotTime.Value, cancellationToken);
    }

    /// <summary>The rows of <see cref="IndexUsageSql"/> at <paramref name="snapshotTime"/>, a capture the caller resolved
    /// through <see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>.</summary>
    public static async Task<List<IndexUsageRow>> GetIndexUsageAsync(
        NpgsqlDataSource postgres, int serverId, int top, DatabaseFilter databases, DateTime snapshotTime, CancellationToken cancellationToken = default)
    {
        var rows = new List<IndexUsageRow>();
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var command = postgres.CreateCommand(IndexUsageSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddInt(command, top);
        DarlingMcpReadParameters.AddTimestamp(command, snapshotTime);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapIndexUsageRow(reader, clock));
        }

        return rows;
    }

    /// <summary>Maps one row of <see cref="IndexUsageSql"/> (14 columns, in the SELECT's order).</summary>
    internal static IndexUsageRow MapIndexUsageRow(DbDataReader reader, ServerClock clock) =>
        new(
            reader.IsDBNull(0) ? "" : reader.GetString(0),
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
            reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
            reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
            reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
            DarlingServerClockReader.ToUtc(clock, reader, 12),
            reader.IsDBNull(13) ? "" : reader.GetString(13));

    /// <summary>
    /// How many index rows the same server and database filter match at the latest snapshot, ignoring the
    /// cap (#2636). One name, or null for every database.
    /// </summary>
    public static Task<long> GetIndexUsageMatchCountAsync(
        NpgsqlDataSource postgres, int serverId, string? databaseName = null, CancellationToken cancellationToken = default) =>
        GetIndexUsageMatchCountAsync(postgres, serverId, DatabaseFilter.One(databaseName), cancellationToken);

    /// <summary>
    /// #5245: the count of the chosen databases' rows, the population the rows read pages over. A caller reading both resolves
    /// the capture once and passes it to the <see cref="DateTime"/> overloads.
    /// </summary>
    public static async Task<long> GetIndexUsageMatchCountAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var snapshotTime = await GetLatestIndexObjectStatsSnapshotTimeAsync(postgres, serverId, cancellationToken);
        return snapshotTime is null
            ? 0
            : await GetIndexUsageMatchCountAsync(postgres, serverId, databases, snapshotTime.Value, cancellationToken);
    }

    /// <summary>The count of <see cref="IndexUsageMatchCountSql"/> at <paramref name="snapshotTime"/>, a capture the caller
    /// resolved through <see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>.</summary>
    public static async Task<long> GetIndexUsageMatchCountAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime snapshotTime, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(IndexUsageMatchCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddTimestamp(command, snapshotTime);

        return await command.ExecuteScalarAsync(cancellationToken) is long count ? count : 0;
    }

    /* ─────────────────────────── object locking ─────────────────────────── */

    /// <summary>
    /// Per-index locking and latch contention at the server's latest capture, only rows with a wait or promotion, most contended
    /// first. $1 server_id, $2 database filter (NULL = all; #5245), $3 cap, $4 collection_time (#8013).
    /// <para>Latest is the server's newest capture, not a per-name MAX, which would keep a renamed-away database forever
    /// (#3876, #3877, #3878). Project <c>ios.collection_time</c> from this statement: a second MAX could hit the next capture
    /// (#3880). The order is total (#5372) so ties at the cap return the same rows.</para>
    /// </summary>
    public const string IndexLockingSql = """
        SELECT
            ios.collection_time,
            ios.database_name,
            ios.schema_name,
            ios.table_name,
            ios.index_name,
            ios.index_type_desc,
            CAST(ios.reserved_mb AS double precision) AS reserved_mb,
            ios.total_rows,
            COALESCE(ios.row_lock_wait_count, 0) AS row_lock_wait_count,
            COALESCE(ios.row_lock_wait_in_ms, 0) AS row_lock_wait_in_ms,
            COALESCE(ios.page_lock_wait_count, 0) AS page_lock_wait_count,
            COALESCE(ios.page_lock_wait_in_ms, 0) AS page_lock_wait_in_ms,
            COALESCE(ios.index_lock_promotion_count, 0) AS index_lock_promotion_count,
            COALESCE(ios.page_latch_wait_in_ms, 0) AS page_latch_wait_in_ms,
            COALESCE(ios.page_io_latch_wait_in_ms, 0) AS page_io_latch_wait_in_ms
        FROM v_index_object_stats ios
        WHERE ios.server_id = $1
        AND   ios.collection_time = $4
        AND (
            COALESCE(ios.row_lock_wait_in_ms, 0) > 0
            OR COALESCE(ios.page_lock_wait_in_ms, 0) > 0
            OR COALESCE(ios.page_latch_wait_in_ms, 0) > 0
            OR COALESCE(ios.page_io_latch_wait_in_ms, 0) > 0
            OR COALESCE(ios.index_lock_promotion_count, 0) > 0
        )
        AND   ($2::text[] IS NULL OR ios.database_name = ANY($2))
        ORDER BY
            COALESCE(ios.row_lock_wait_in_ms, 0) + COALESCE(ios.page_lock_wait_in_ms, 0)
            + COALESCE(ios.page_latch_wait_in_ms, 0) + COALESCE(ios.page_io_latch_wait_in_ms, 0) DESC,
            COALESCE(ios.index_lock_promotion_count, 0) DESC,
            ios.database_name, ios.schema_name, ios.table_name, ios.index_name NULLS LAST
        LIMIT $3
        """;

    /// <summary>
    /// The newest <c>is_optimized_locking_on</c> per database, anchored on the server's newest <c>capture_time</c> (projected
    /// for the latest-anchor census) so a dropped database's old flag does not survive. NULL means unknown. $1 server_id,
    /// $2 database filter (NULL = all; #5245).
    /// </summary>
    public const string OptimizedLockingFlagsSql = """
        SELECT is_optimized_locking_on, capture_time
        FROM database_config
        WHERE server_id = $1
        AND   capture_time = (SELECT MAX(capture_time) FROM database_config WHERE server_id = $1)
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        """;

    /// <summary>The shared optimized-locking note when any database's newest flag is true; null otherwise. #5245: with a
    /// <paramref name="databases"/> selection only the CHOSEN databases' flags count, so the note never warns about a
    /// database the page does not show.</summary>
    public static Task<string?> GetOptimizedLockingNoteAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        GetOptimizedLockingNoteAsync(postgres, serverId, DatabaseFilter.All, cancellationToken);

    /// <summary>The note over a selection: see <see cref="GetOptimizedLockingNoteAsync(NpgsqlDataSource,int,CancellationToken)"/>;
    /// only the <paramref name="databases"/> chosen count (#5245).</summary>
    public static async Task<string?> GetOptimizedLockingNoteAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var flags = new List<bool?>();
        await using var command = postgres.CreateCommand(OptimizedLockingFlagsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            flags.Add(reader.IsDBNull(0) ? null : reader.GetBoolean(0));
        return OptimizedLockingNote.For(flags);
    }

    /// <summary>The server's latest-capture locking rows over every database, most contended first, at most
    /// <paramref name="top"/>: <see cref="GetIndexLockingAsync(NpgsqlDataSource,int,int,DatabaseFilter,CancellationToken)"/>
    /// with <see cref="DatabaseFilter.All"/>.</summary>
    public static Task<List<IndexLockingRow>> GetIndexLockingAsync(
        NpgsqlDataSource postgres, int serverId, int top, CancellationToken cancellationToken = default) =>
        GetIndexLockingAsync(postgres, serverId, top, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// #5245: the server's latest-capture locking rows, most contended first, at most <paramref name="top"/>.
    /// <paramref name="databases"/> is <see cref="DatabaseFilter.All"/> for every database, otherwise only the CHOSEN databases' rows
    /// are ranked and capped. The anchor stays the server's newest capture, so a filtered and an unfiltered call read the same
    /// instant. The names bind as one text[].
    /// </summary>
    public static async Task<List<IndexLockingRow>> GetIndexLockingAsync(
        NpgsqlDataSource postgres, int serverId, int top, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var rows = new List<IndexLockingRow>();
        var snapshotTime = await GetLatestIndexObjectStatsSnapshotTimeAsync(postgres, serverId, cancellationToken);
        if (snapshotTime is null)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(IndexLockingSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddInt(command, top);
        DarlingMcpReadParameters.AddTimestamp(command, snapshotTime.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new IndexLockingRow(
                /* #3880: ordinal 0 is the snapshot's stamp, the read's own anchor column. */
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? 0 : reader.GetDouble(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : reader.GetInt64(14)));
        }

        return rows;
    }

    /// <summary>
    /// #5311: ONE index's four detail counters at the server's latest capture, for the web Locking page's detail pane. The index is
    /// named by database ($2, bound as the list read binds its <c>text[]</c>), schema ($3), table ($4) and index name ($5, NULL names
    /// a heap, hence <c>IS NOT DISTINCT FROM</c>). The anchor is the list read's, so a detail row is the instant its list row showed.
    /// $6 is that capture's collection_time (<see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>; #8013).
    /// </summary>
    public const string IndexLockingDetailSql = """
        SELECT
            ios.collection_time,
            ios.database_name,
            ios.schema_name,
            ios.table_name,
            ios.index_name,
            COALESCE(ios.row_lock_count, 0) AS row_lock_count,
            COALESCE(ios.page_lock_count, 0) AS page_lock_count,
            COALESCE(ios.page_latch_wait_count, 0) AS page_latch_wait_count,
            COALESCE(ios.page_io_latch_wait_count, 0) AS page_io_latch_wait_count
        FROM v_index_object_stats ios
        WHERE ios.server_id = $1
        AND   ios.collection_time = $6
        AND   ($2::text[] IS NULL OR ios.database_name = ANY($2))
        AND   ios.schema_name = $3
        AND   ios.table_name = $4
        AND   ios.index_name IS NOT DISTINCT FROM $5
        LIMIT 1
        """;

    /// <summary>
    /// #5311: the one index <see cref="IndexLockingDetailSql"/> names, or null when the latest capture holds no such index.
    /// <paramref name="database"/> must name a database (a blank one would be the "every database" filter): the caller refuses it.
    /// </summary>
    public static async Task<IndexLockingDetailRow?> GetIndexLockingDetailAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter database, string schema, string table, string? index,
        CancellationToken cancellationToken = default)
    {
        if (database.IsAll) throw new ArgumentException("A detail read names one database.", nameof(database));
        var snapshotTime = await GetLatestIndexObjectStatsSnapshotTimeAsync(postgres, serverId, cancellationToken);
        if (snapshotTime is null) return null;
        await using var command = postgres.CreateCommand(IndexLockingDetailSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(database.Parameter());
        DarlingMcpReadParameters.AddText(command, schema);
        DarlingMcpReadParameters.AddText(command, table);
        DarlingMcpReadParameters.AddNullableText(command, index);
        DarlingMcpReadParameters.AddTimestamp(command, snapshotTime.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken)) return null;
        return new IndexLockingDetailRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            reader.IsDBNull(3) ? "" : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt64(8));
    }

    /* ─────────────────────────── database sizes ─────────────────────────── */

    /// <summary>
    /// The latest per-file database-size snapshot. $1 server_id, $2 collection_time, $3 database filter (NULL = all; #5244).
    /// <para>#4245: bind the snapshot as a literal. A correlated <c>MAX(collection_time)</c> subquery makes TimescaleDB plan
    /// every retained chunk.</para>
    /// </summary>
    public const string DatabaseSizeLatestSql = $"""
        SELECT
            collection_time,
            database_name,
            file_name,
            file_type_desc,
            CAST(total_size_mb AS double precision) AS total_size_mb,
            CAST(used_size_mb AS double precision) AS used_size_mb,
            CAST(auto_growth_mb AS double precision) AS auto_growth_mb,
            CAST(max_size_mb AS double precision) AS max_size_mb,
            {VolumeKey.Sql} AS volume_mount_point,
            CAST(volume_total_mb AS double precision) AS volume_total_mb,
            CAST(volume_free_mb AS double precision) AS volume_free_mb,
            file_id,
            is_percent_growth,
            CAST(growth_pct AS double precision) AS growth_pct
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   collection_time = $2
        AND   ($3::text[] IS NULL OR database_name = ANY($3))
        ORDER BY lower(database_name), database_name, file_type_desc, file_name
        """;

    /// <summary>The windowed half of <see cref="GetLatestSnapshotTimeAsync"/>: bounded below so the planner can
    /// exclude every chunk outside the window at plan time. $1 server_id, $2 window start. No upper bound: this
    /// is a *latest* read, and bounding above by "now" would hide a snapshot the collector host stamped a few
    /// minutes ahead of this reader's own clock (#4245 follow-up).</summary>
    public const string DatabaseSizeLatestSnapshotWindowedProbeSql = """
        SELECT MAX(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        """;

    /// <summary>The fully unbounded fallback half of <see cref="GetLatestSnapshotTimeAsync"/>, reached only
    /// when the windowed probe finds nothing. $1 server_id. No bound at all — the same shape the pre-#4245
    /// correlated subquery had, reached only for the rare stale-or-empty-server case.</summary>
    public const string DatabaseSizeLatestSnapshotFallbackProbeSql = """
        SELECT MAX(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
        """;

    public static Task<List<DatabaseSizeRow>> GetLatestDatabaseSizesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        GetLatestDatabaseSizesAsync(postgres, serverId, DatabaseFilter.All, null, cancellationToken);

    /// <summary>#5244: <see cref="GetLatestDatabaseSizesAsync(NpgsqlDataSource,int,CancellationToken)"/> over a SET of databases
    /// (<see cref="DatabaseFilter.All"/> = every database): the files of the chosen databases at the server's newest snapshot,
    /// or its newest at or before <paramref name="asOfUtc"/>.</summary>
    public static async Task<List<DatabaseSizeRow>> GetLatestDatabaseSizesAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime? asOfUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<DatabaseSizeRow>();
        var snapshotTime = await GetLatestSnapshotTimeAsync(postgres, serverId, asOfUtc, cancellationToken);
        if (snapshotTime is null)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(DatabaseSizeLatestSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, snapshotTime.Value);
        command.Parameters.Add(databases.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new DatabaseSizeRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                /* NULL is the Hyperscale log file: it stays null, never 0. */
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5),
                reader.IsDBNull(6) ? null : reader.GetDouble(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetString(8),
                reader.IsDBNull(9) ? null : reader.GetDouble(9),
                reader.IsDBNull(10) ? null : reader.GetDouble(10),
                /* NULL is the one row another database on an Azure SQL Database server gets: it has no file id. */
                reader.IsDBNull(11) ? null : reader.GetInt32(11),
                /* #5633 item 6: a percent-growth file stores its step as a percentage (growth_pct), so auto_growth_mb alone read as null. */
                reader.IsDBNull(12) ? null : reader.GetBoolean(12),
                reader.IsDBNull(13) ? null : reader.GetDouble(13)));
        }

        return rows;
    }

    /// <summary>The newest <c>database_size_stats</c> snapshot for one server (#4245): a windowed probe over the last two days first,
    /// so the planner excludes other chunks at plan time, then an unbounded probe only when the window is empty (collection stopped
    /// over two days ago). Two days is headroom over the roughly hourly cadence (<c>CollectorScheduleDefaults["database_size_stats"]</c>).
    /// The windowed MAX, when it finds a row, IS the true MAX. Null when the server has no history. Neither probe bounds above by
    /// "now": the collector host's clock is not this reader's, and a snapshot stamped in its future is still the latest.</summary>
    internal static Task<DateTime?> GetLatestSnapshotTimeAsync(NpgsqlDataSource postgres, int serverId, DateTime? asOfUtc, CancellationToken cancellationToken) =>
        asOfUtc is DateTime at
            ? ProbeSnapshotTimeAsOfAsync(postgres, DatabaseSizeSnapshotAsOfSql, serverId, at, AsOfSnapshot.HourlyLookback, cancellationToken)
            : ProbeLatestSnapshotTimeAsync(
                postgres, DatabaseSizeLatestSnapshotWindowedProbeSql, DatabaseSizeLatestSnapshotFallbackProbeSql, serverId, windowDays: 2, cancellationToken);

    /// <summary>The newest size snapshot at or before a given time (#13582). $1 server_id, $2 search start, $3 the time.</summary>
    public const string DatabaseSizeSnapshotAsOfSql = """
        SELECT MAX(collection_time)
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        """;

    /// <summary>Runs an as-of probe ($1 server_id, $2 search start, $3 the time): the newest snapshot in that range, or null.</summary>
    internal static async Task<DateTime?> ProbeSnapshotTimeAsOfAsync(
        NpgsqlDataSource postgres, string probeSql, int serverId, DateTime asOfUtc, TimeSpan lookback, CancellationToken cancellationToken)
    {
        await using var probe = postgres.CreateCommand(probeSql);
        probe.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(probe, serverId);
        DarlingMcpReadParameters.AddTimestamp(probe, asOfUtc - lookback);
        DarlingMcpReadParameters.AddTimestamp(probe, asOfUtc);
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime stamp ? stamp : null;
    }

    /// <summary>The windowed half of <see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>: bounded below so the planner
    /// can exclude every chunk outside the window at plan time. $1 server_id, $2 window start. No upper bound, for the
    /// reason <see cref="DatabaseSizeLatestSnapshotWindowedProbeSql"/> has none (#8013).</summary>
    public const string IndexObjectStatsLatestSnapshotWindowedProbeSql = """
        SELECT MAX(collection_time)
        FROM v_index_object_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        """;

    /// <summary>The fully unbounded fallback half of <see cref="GetLatestIndexObjectStatsSnapshotTimeAsync"/>, reached only
    /// when the windowed probe finds nothing. $1 server_id (#8013).</summary>
    public const string IndexObjectStatsLatestSnapshotFallbackProbeSql = """
        SELECT MAX(collection_time)
        FROM v_index_object_stats
        WHERE server_id = $1
        """;

    /// <summary>#8013: the newest <c>index_object_stats</c> snapshot for one server, the sibling of
    /// <see cref="GetLatestSnapshotTimeAsync"/> for the index reads. The collector runs daily
    /// (<c>CollectorScheduleDefaults["index_object_stats"]</c>), so the window is three days: one missed run still lands inside it. The
    /// fallback keeps the result identical to an unbounded <c>MAX(collection_time)</c>. Null when the server has no index history.</summary>
    internal static Task<DateTime?> GetLatestIndexObjectStatsSnapshotTimeAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken) =>
        ProbeLatestSnapshotTimeAsync(
            postgres, IndexObjectStatsLatestSnapshotWindowedProbeSql, IndexObjectStatsLatestSnapshotFallbackProbeSql, serverId, windowDays: 3, cancellationToken);

    /// <summary>The windowed-then-unbounded probe both resolvers above run: the windowed statement's MAX, when it finds any
    /// row, IS the true unbounded MAX (no row older than the window can be newer than a row inside it), so the fallback
    /// only fires when the window is genuinely empty. Neither statement bounds above by "now".</summary>
    private static async Task<DateTime?> ProbeLatestSnapshotTimeAsync(
        NpgsqlDataSource postgres, string windowedProbeSql, string fallbackProbeSql, int serverId, int windowDays, CancellationToken cancellationToken)
    {
        var windowStart = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-windowDays), DateTimeKind.Unspecified);

        await using (var probe = postgres.CreateCommand(windowedProbeSql))
        {
            probe.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(probe, serverId);
            DarlingMcpReadParameters.AddTimestamp(probe, windowStart);
            var windowed = await probe.ExecuteScalarAsync(cancellationToken);
            if (windowed is DateTime windowedStamp)
            {
                return windowedStamp;
            }
        }

        await using var fallback = postgres.CreateCommand(fallbackProbeSql);
        fallback.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(fallback, serverId);
        var unbounded = await fallback.ExecuteScalarAsync(cancellationToken);
        return unbounded is DateTime unboundedStamp ? unboundedStamp : null;
    }
}
