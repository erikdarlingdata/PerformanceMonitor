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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>A history row that closed an alert where nothing could send the resolution. <paramref name="AlertTime"/> is the stored value.
/// <paramref name="CustomMetric"/> is the deleted rule's metric name, null for a removed external source's row.</summary>
public sealed record UnsentTeardown(
    DateTime AlertTime, int ServerId, string ServerName, string Title, string DetailText, string? ContextJson, string? CustomMetric);

/// <summary>
/// The closing rows that a rule's delete or an external source's removal wrote for the service to send. A rule's delete can run on a
/// login that may not write the alert log, so its row is known by the metric name at the end of its text. A removed source's row
/// carries <see cref="ContextMember"/>.
/// </summary>
public sealed class TeardownResolutionStore
{
    /// <summary>The <c>context_json</c> member that holds what the service needs to send a removed source's resolution.</summary>
    public const string ContextMember = "Teardown";

    /// <summary>How long a row waits for the service. An older row stays as it is.</summary>
    public static readonly TimeSpan Window = TimeSpan.FromDays(7);

    /* A rule that still exists was not deleted: the delete's transaction is open or was abandoned. A removed source that is back and
       fires the same alert is closed by its own clear. The server is compared by key, since its name can change. $1 the oldest row time, $2 the external metric prefix. */
    private const string ListSql = @"
SELECT l.alert_time, l.server_id, l.server_name, l.metric_name, l.detail_text, l.context_json, d.custom_metric
FROM config_alert_log AS l
CROSS JOIN LATERAL (SELECT substring(l.detail_text FROM '" + CustomAlertTeardown.ReasonDeleted + @" \((" + CustomAlertTeardown.MetricPrefix + @"[0-9]+)\)$') AS custom_metric) AS d
WHERE l.alert_time >= $1
AND   l.notification_type = 'none'
AND   NOT l.alert_sent
AND   ((l.context_json IS NULL
        AND d.custom_metric IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM custom_alert_rules AS r WHERE '" + CustomAlertTeardown.MetricPrefix + @"' || r.id::text = d.custom_metric))
    OR (strpos(COALESCE(l.context_json, ''), '""" + ContextMember + @""":') > 0
        AND NOT EXISTS (" + FiringSourceSql + @"
            AND   e.server_key = l.context_json::jsonb -> '" + ContextMember + @"' ->> 'ServerKey'
            AND   $2 || s.source_name || ':' || e.alert_key || ' Resolved' = l.metric_name)))
ORDER BY l.alert_time DESC
LIMIT 200";

    private const string FiringSourceSql = @"
            SELECT 1
            FROM config.external_alert_state AS e
            JOIN config.external_alert_source AS s ON s.source_id = e.source_id
            WHERE e.firing";

    private const string FiresAgainSql = "SELECT EXISTS (" + FiringSourceSql + @"
            AND   e.server_key = $1
            AND   $2 || s.source_name || ':' || e.alert_key || ' Resolved' = $3)";

    private const string TakeSql = @"
DELETE FROM config_alert_log
WHERE alert_time = $1
AND   server_id = $2
AND   metric_name = $3
AND   notification_type = 'none'
AND   NOT alert_sent
AND   detail_text = $4
AND   context_json IS NOT DISTINCT FROM $5";

    private readonly NpgsqlDataSource _postgres;
    private readonly int _commandTimeoutSeconds;

    public TeardownResolutionStore(NpgsqlDataSource postgres, int commandTimeoutSeconds)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _commandTimeoutSeconds = commandTimeoutSeconds;
    }

    /// <summary>The closing rows whose resolution was not sent yet, newest first: a row whose send keeps failing
    /// stays in the list, and must not hold back a newer one.</summary>
    public async Task<IReadOnlyList<UnsentTeardown>> ListUnsentAsync(
        DateTime nowUtc, string externalMetricPrefix, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(ListSql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(Timestamp(nowUtc - Window));
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = externalMetricPrefix });
        var rows = new List<UnsentTeardown>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new UnsentTeardown(
                reader.GetDateTime(0), reader.GetInt32(1), reader.GetString(2), reader.GetString(3), reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return rows;
    }

    /// <summary>Whether the removed source is back and fires the row's alert again, which can happen after the row was listed.</summary>
    public async Task<bool> FiresAgainAsync(
        UnsentTeardown row, string serverKey, string externalMetricPrefix, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(row);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(FiresAgainSql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = serverKey });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = externalMetricPrefix });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = row.Title });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>Takes the row out, so its alert reads as open again and the send finds the delivered fires. The send writes the
    /// closing row back with its outcome. False when the row is already gone.</summary>
    public async Task<bool> TakeAsync(UnsentTeardown row, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(row);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(TakeSql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(Timestamp(row.AlertTime));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = row.ServerId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = row.Title });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = row.DetailText });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.ContextJson ?? DBNull.Value });
        return await command.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private static NpgsqlParameter Timestamp(DateTime value) =>
        new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) };
}
