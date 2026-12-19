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
/// Reads <c>collect.pg_instance_events</c> (#12056), the control-plane events of an Aurora or RDS PostgreSQL instance, for
/// <c>get_pg_instance_events</c>. One row per event, a handful a day, so the read is a plain windowed scan on the table's
/// <c>(server_id, collection_time)</c> index with no dedupe: the ingestor drops everything at or before its watermark, so an event
/// is stored once.
///
/// <para><b>Windowed on <c>event_time</c></b>, the time AWS stamped the event, not on <c>collection_time</c>: the first run stores
/// events from before itself, and "the last day" means when it happened. The lower <c>collection_time</c> bound is true of every row
/// the window admits (an event is collected after it occurs), so it lets the planner use the index.</para>
///
/// <para><b>The page contract</b> follows the log events read: the caller's limit is a bound parameter, the tool fetches one more row
/// than it shows and observes truncation, and <c>window_total</c> counts the window under the same kind filter on the same statement.</para>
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

    /// <summary>One instance of the cluster in the newest snapshot (#12056). <c>ObservedUtc</c> is when AWS was asked, which can be an hour before the snapshot.</summary>
    public readonly record struct PgInstanceClusterMemberRow(
        string MemberId,
        string Role,
        string? ParameterGroupStatus,
        DateTime? ObservedUtc);

    /// <summary>One maintenance action AWS has queued, in the newest snapshot (#12056).</summary>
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
        AND   (NOT $6::boolean OR COALESCE(e.event_kind, 'other') <> 'other')
        ORDER BY e.event_time DESC, e.source_id
        LIMIT $5
        """;

    /// <summary>
    /// The newest datapoint per signal and source in the window (#12056), from <c>pg_instance_metrics</c>. The table holds a handful of
    /// rows per collection, so <c>DISTINCT ON</c> over the window is a small scan on the <c>(server_id, collection_time)</c> index. A signal
    /// that stopped publishing keeps its last datapoint here with its own <c>metric_time</c>, which the tool shows.
    /// </summary>
    public const string SignalsSql = """
        SELECT DISTINCT ON (m.source_id, m.metric_name)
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
        ORDER BY m.source_id, m.metric_name, m.metric_time DESC
        """;

    /// <summary>
    /// The rows of the newest snapshot of <c>pg_instance_cluster</c> in the window (#12056). The collector writes the whole cluster shape and the
    /// whole list of queued maintenance at one <c>collection_time</c> per run, so the newest <c>collection_time</c> is the current picture and an
    /// action AWS has finished is simply absent from it. The cap is far above a cluster's member count and a handful of queued actions.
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
            c.opt_in_status
        FROM pg_instance_cluster AS c
        WHERE c.server_id = $1
        AND   c.collection_time = (
                  SELECT MAX(n.collection_time)
                  FROM pg_instance_cluster AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time > $2
                  AND   n.collection_time <= $3)
        ORDER BY c.row_kind, c.item_id, c.action
        LIMIT 500
        """;

    /// <summary>The newest cluster snapshot in the window, or null when none was stored in it.</summary>
    public static async Task<PgInstanceClusterSnapshot?> GetClusterAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var members = new List<PgInstanceClusterMemberRow>();
        var maintenance = new List<PgInstanceMaintenanceRow>();
        DateTime? collectedAt = null;

        await using var command = dataSource.CreateCommand(ClusterSql);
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
                    ObservedUtc: Utc(reader, 5)));
            }
        }

        return collectedAt is null ? null : new PgInstanceClusterSnapshot(collectedAt.Value, members, maintenance);
    }

    private static DateTime? Utc(NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

    public static async Task<IReadOnlyList<PgInstanceSignalRow>> GetSignalsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceSignalRow>();

        await using var command = dataSource.CreateCommand(SignalsSql);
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
    /// into <c>other</c> (the daily automated backup, for one): the Daily Health Report asks for that, and <c>get_pg_instance_events</c> does not,
    /// because it labels each row with its kind (#12056).
    /// </summary>
    public static async Task<PgInstanceEventsPage> GetEventsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? eventKind,
        int limit,
        bool excludeOther = false,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceEventRow>();
        var windowTotal = 0;

        await using var command = dataSource.CreateCommand(EventsSql);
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
