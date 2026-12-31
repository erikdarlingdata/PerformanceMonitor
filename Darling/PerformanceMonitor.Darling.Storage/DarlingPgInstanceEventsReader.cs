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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_instance_events</c> (#12056), Aurora/RDS PostgreSQL control-plane events, for <c>get_pg_instance_events</c>.
/// Few rows a day and no dedupe: the ingestor drops everything at or before its watermark.
/// <para>Windowed on <c>event_time</c> (AWS's stamp), since the first run stores older events. The <c>collection_time</c> lower bound
/// holds for every admitted row and lets the planner use the index.</para>
/// <para>Paging follows the log events read: bound limit, one extra row to see truncation, <c>window_total</c> under the same
/// filter.</para>
/// </summary>
public static class DarlingPgInstanceEventsReader
{
    public readonly record struct PgInstanceEventRow(
        DateTime EventTimeUtc,
        string SourceType,
        string SourceId,
        string EventKind,
        string Categories,
        string Message);

    /// <summary>The newest datapoint of one CloudWatch signal of one instance or cluster (#12056).</summary>
    public readonly record struct PgInstanceSignalRow(
        string SourceId,
        string MetricName,
        double Value,
        string Unit,
        DateTime MetricTimeUtc);

    /// <summary>One instance of the cluster in the newest snapshot (#12056). <c>ObservedUtc</c> is when the provider was asked, which on AWS can be an hour before the snapshot.</summary>
    public readonly record struct PgInstanceClusterMemberRow(
        string MemberId,
        string Role,
        string? ParameterGroupStatus,
        DateTime? ObservedUtc,
        string? InstanceClass = null,
        string? StorageType = null,
        string? State = null,
        string? Availability = null);

    /// <summary>One maintenance action the provider has queued, in the newest snapshot (#12056).</summary>
    public readonly record struct PgInstanceMaintenanceRow(
        string ItemId,
        string Action,
        string Description,
        DateTime? CurrentApplyDateUtc,
        DateTime? AutoAppliedAfterDateUtc,
        string? OptInStatus);

    /// <summary>The newest cluster snapshot of a server in the window: when it was collected, its members and its queued maintenance (#12056).</summary>
    public sealed record PgInstanceClusterSnapshot(
        DateTime CollectionTimeUtc,
        IReadOnlyList<PgInstanceClusterMemberRow> Members,
        IReadOnlyList<PgInstanceMaintenanceRow> Maintenance);

    /// <summary>How the run that stored a cluster snapshot ended (#13143).</summary>
    public sealed record PgInstanceClusterRun(string Status, string? ErrorMessage, DateTime LoggedUtc)
    {
        /// <summary>Whether the run read the maintenance list. Any status but SUCCESS stored the members only, and so did a run whose note says it did not look (#13242).</summary>
        public bool ReadMaintenance => string.Equals(Status, "SUCCESS", StringComparison.Ordinal) && !CollectorHealthClassifier.IsDidNotLookNote(ErrorMessage);
    }

    /// <summary>How many databases of an Azure SQL logical server one run of the metrics collector reads. The runs take turns (#13407).</summary>
    public const int AzureSqlDatabasesPerRun = 50;

    /// <summary>Why a database of a large Azure SQL server can have no figures in a window.</summary>
    public static readonly string DatabaseTurnsNote =
        $"One run reads the metrics of at most {AzureSqlDatabasesPerRun} databases, and the next run continues with the next names. "
        + "A database without figures may not have had its turn in this window.";

    /// <summary>How many databases of the newest state list have no figures in the window, or null when all have, or when one run reads the whole server.</summary>
    public static int? DatabasesWithoutSignals(IReadOnlyList<PgInstanceSignalRow> signals, PgInstanceClusterSnapshot? state)
    {
        if (state is null || state.Members.Count <= AzureSqlDatabasesPerRun)
        {
            return null;
        }

        var read = signals.Select(s => s.SourceId).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var without = state.Members.Count(m => !read.Contains(m.MemberId));
        return without == 0 ? null : without;
    }

    /// <summary>The rows plus the window's event count under the same kind filter.</summary>
    public readonly record struct PgInstanceEventsPage(IReadOnlyList<PgInstanceEventRow> Rows, int WindowTotal);

    /// <summary>Events in the window, newest first. <c>$4</c> is the kind or NULL for all, <c>$5</c> the row limit.</summary>
    public const string EventsSql = """
        SELECT
            e.event_time,
            e.source_type,
            e.source_id,
            e.event_kind,
            e.categories,
            e.message,
            COUNT(*) OVER ()::int AS window_total
        FROM pg_instance_events AS e
        WHERE e.server_id = $1
        AND   e.event_time > $2
        AND   e.event_time <= $3
        AND   e.collection_time >= $2
        AND   ($4::text IS NULL OR e.event_kind = $4)
        AND   (NOT $6::boolean OR COALESCE(e.event_kind, 'other') <> 'other' OR e.categories ILIKE '%configuration change%'
               OR (e.source_type IN ('cloudsql-instance', 'alloydb-instance', 'alloydb-cluster') AND lower(e.categories) = 'update')
               OR (e.source_type IN ('flexible-server', 'horizondb-cluster')
                   AND lower(e.categories) IN ('flexibleservers/write', 'flexibleservers/configurations/write', 'clusters/write', 'clusters/pools/write')))
        ORDER BY e.event_time DESC, e.source_id
        LIMIT $5
        """;

    /// <summary>
    /// The newest datapoint per signal and source in the window (#12056), from <c>pg_instance_metrics</c>. A signal that stopped publishing
    /// keeps its last datapoint with its own <c>metric_time</c>, which the tool shows. Sources compare without case: stored rows can carry an
    /// RDS identifier in the case the host name was typed in (#13384).
    /// </summary>
    public const string SignalsSql = """
        SELECT DISTINCT ON (lower(m.source_id), m.metric_name)
            m.source_id,
            m.metric_name,
            m.metric_value,
            m.unit,
            m.metric_time
        FROM pg_instance_metrics AS m
        WHERE m.server_id = $1
        AND   m.metric_time > $2
        AND   m.metric_time <= $3
        AND   m.collection_time >= $2
        ORDER BY lower(m.source_id), m.metric_name, m.metric_time DESC
        """;

    /// <summary>
    /// The rows of the newest snapshot of <c>pg_instance_cluster</c> in the window (#12056). The collector writes the whole cluster shape and
    /// queued maintenance at one <c>collection_time</c> per run, so an action AWS has finished is absent from the newest one. An Azure SQL
    /// logical server can have 5,000 databases, each one row, so the limit holds them all.
    /// </summary>
    public const string ClusterSql = """
        SELECT
            c.collection_time,
            c.row_kind,
            c.item_id,
            c.role,
            c.parameter_group_status,
            c.observed_time,
            c.action,
            c.description,
            c.current_apply_date,
            c.auto_applied_after_date,
            c.opt_in_status,
            c.instance_class,
            c.storage_type,
            c.state,
            c.availability
        FROM pg_instance_cluster AS c
        WHERE c.server_id = $1
        AND   c.collection_time = (
                  SELECT MAX(n.collection_time)
                  FROM pg_instance_cluster AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time > $2
                  AND   n.collection_time <= $3)
        ORDER BY c.row_kind, c.item_id, c.action
        LIMIT 6000
        """;

    /// <summary>The same four statements over the <c>instance_cloud</c> tables of a SQL Server target (#13241), which have the same columns.</summary>
    public static readonly string SqlServerEventsSql = EventsSql.Replace("pg_instance_events", "instance_cloud_events", StringComparison.Ordinal);

    /// <inheritdoc cref="SqlServerEventsSql"/>
    public static readonly string SqlServerSignalsSql = SignalsSql.Replace("pg_instance_metrics", "instance_cloud_metrics", StringComparison.Ordinal);

    /// <inheritdoc cref="SqlServerEventsSql"/>
    public static readonly string SqlServerClusterSql = ClusterSql.Replace("pg_instance_cluster", "instance_cloud_state", StringComparison.Ordinal);

    /// <inheritdoc cref="SqlServerEventsSql"/>
    public static readonly string SqlServerClusterRunSql = ClusterRunSql.Replace("pg_instance_cluster", "instance_cloud_state", StringComparison.Ordinal);

    /// <summary>The newest cluster snapshot in the window, or null when none was stored in it.</summary>
    public static async Task<PgInstanceClusterSnapshot?> GetClusterAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        bool isSqlServer = false, CancellationToken cancellationToken = default)
    {
        var members = new List<PgInstanceClusterMemberRow>();
        var maintenance = new List<PgInstanceMaintenanceRow>();
        DateTime? collectedAt = null;

        await using var command = dataSource.CreateCommand(isSqlServer ? SqlServerClusterSql : ClusterSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            collectedAt ??= DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);

            if (string.Equals(reader.GetString(1), "maintenance", StringComparison.Ordinal))
            {
                maintenance.Add(new PgInstanceMaintenanceRow(
                    ItemId: reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                    Action: reader.IsDBNull(6) ? string.Empty : reader.GetString(6),
                    Description: reader.IsDBNull(7) ? string.Empty : reader.GetString(7),
                    CurrentApplyDateUtc: Utc(reader, 8),
                    AutoAppliedAfterDateUtc: Utc(reader, 9),
                    OptInStatus: reader.IsDBNull(10) ? null : reader.GetString(10)));
            }
            else
            {
                members.Add(new PgInstanceClusterMemberRow(
                    MemberId: reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                    Role: reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
                    ParameterGroupStatus: reader.IsDBNull(4) ? null : reader.GetString(4),
                    ObservedUtc: Utc(reader, 5),
                    InstanceClass: reader.IsDBNull(11) ? null : reader.GetString(11),
                    StorageType: reader.IsDBNull(12) ? null : reader.GetString(12),
                    State: reader.IsDBNull(13) ? null : reader.GetString(13),
                    Availability: reader.IsDBNull(14) ? null : reader.GetString(14)));
            }
        }

        return collectedAt is null ? null : new PgInstanceClusterSnapshot(collectedAt.Value, members, maintenance);
    }

    /// <summary>
    /// The run that stored one snapshot (#13143). A run is logged after its rows are written, so it is the first one logged at or after the
    /// snapshot and before the next one. $1 server_id, $2 the snapshot's collection_time.
    /// </summary>
    public const string ClusterRunSql = """
        SELECT l.status, l.error_message, l.collection_time
        FROM collection_log AS l
        WHERE l.server_id = $1
        AND   l.collector_name = 'pg_instance_cluster'
        AND   l.collection_time >= $2
        AND   l.collection_time < COALESCE((
                  SELECT MIN(n.collection_time)
                  FROM pg_instance_cluster AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time > $2), 'infinity'::timestamp)
        ORDER BY l.collection_time, l.log_id
        LIMIT 1
        """;

    /// <summary>The run that stored the snapshot, or null when no run is logged for it.</summary>
    public static async Task<PgInstanceClusterRun?> GetClusterRunAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime snapshotUtc, bool isSqlServer = false, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(isSqlServer ? SqlServerClusterRunSql : ClusterRunSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(snapshotUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken)
            ? new PgInstanceClusterRun(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc))
            : null;
    }

    private static DateTime? Utc(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

    public static async Task<IReadOnlyList<PgInstanceSignalRow>> GetSignalsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        bool isSqlServer = false, CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceSignalRow>();

        await using var command = dataSource.CreateCommand(isSqlServer ? SqlServerSignalsSql : SignalsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgInstanceSignalRow(
                SourceId: reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                MetricName: reader.GetString(1),
                Value: reader.GetDouble(2),
                Unit: reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
                MetricTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc)));
        }

        return rows;
    }

    /// <summary>
    /// The events of the window, newest first. <paramref name="excludeOther"/> leaves out the routine events <c>RdsEventsReader.Classify</c> sorts
    /// into <c>other</c> (the daily automated backup, for one), for the Daily Health Report (#12056). A storage, class or Multi-AZ change is
    /// <c>other</c> too, but RDS files it under "configuration change", so it stays (#13242).
    /// A settings change at Google or Azure has the operation's own name as its category, so it stays by that name (#13419).
    /// </summary>
    public static async Task<PgInstanceEventsPage> GetEventsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? eventKind,
        int limit,
        bool excludeOther = false,
        bool isSqlServer = false, CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceEventRow>();
        var windowTotal = 0;

        await using var command = dataSource.CreateCommand(isSqlServer ? SqlServerEventsSql : EventsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter<string?>
        {
            TypedValue = string.IsNullOrWhiteSpace(eventKind) ? null : eventKind,
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text,
        });
        command.Parameters.AddWithValue(limit);
        command.Parameters.AddWithValue(excludeOther);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgInstanceEventRow(
                EventTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                SourceType: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                SourceId: reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                EventKind: reader.IsDBNull(3) ? "other" : reader.GetString(3),
                Categories: reader.IsDBNull(4) ? string.Empty : reader.GetString(4),
                Message: reader.IsDBNull(5) ? string.Empty : reader.GetString(5)));

            windowTotal = reader.GetInt32(6);
        }

        return new PgInstanceEventsPage(rows, windowTotal);
    }
}
