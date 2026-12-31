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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One stored batch, procedure call or error of a marked login. <see cref="PrincipalName"/> is the mark's name, or the login that connected after an unmark.</summary>
public sealed record AgentActivityRow(
    long ActivityId, DateTime EventTimeUtc, int ServerId, string ServerName, long IdentityId, string? PrincipalName, string EventType, string? DatabaseName,
    string? ClientAppName, string? ClientHostName, string? RequestTag, string? ObjectName, string? StatementText, long? RowCount, long? DurationMicroseconds);

/// <summary>What one identity ran in the window, over every matching row and not only the page.</summary>
public sealed record AgentActivitySummary(
    long IdentityId, string? PrincipalName, long EventCount, DateTime FirstEventUtc, DateTime LastEventUtc, IReadOnlyList<string> Databases);

/// <summary>The place in the newest-first order where a page ended.</summary>
public sealed record AgentActivityCursor(DateTime EventTimeUtc, long ActivityId);

/// <summary>Which rows a read wants. A null part does not narrow it. The window is after the start and up to the end.</summary>
public sealed record AgentActivityFilter(
    int? ServerId, DateTime StartUtc, DateTime EndUtc, long? IdentityId = null, string? PrincipalName = null, string? RequestTag = null);

/// <summary>The reads of <c>collect.agent_activity</c> (#14086) for the MCP tool, the web page and the Viewer.</summary>
public static class DarlingAgentActivityReader
{
    /// <summary>The window of the web page and the Viewer: the default retention of the rows.</summary>
    public const int PageHoursBack = 168;

    public const string NoMarkText = "No agent identity is marked.";

    /* A row is stored after its event, so collection_time narrows the index range. The day covers a monitored server whose clock runs ahead. */
    private const string From = @"
FROM collect.agent_activity AS a
LEFT JOIN config.agent_identities AS i
  ON i.identity_id = a.identity_id
LEFT JOIN collect.servers AS sv
  ON sv.server_id = a.server_id
WHERE a.collection_time > $2 - interval '1 day'
AND   a.event_time > $2
AND   a.event_time <= $3
AND   ($1::integer IS NULL OR a.server_id = $1)
AND   ($4::bigint IS NULL OR a.identity_id = $4)
AND   ($5::text IS NULL OR lower(COALESCE(i.principal_name, a.session_login_name)) = lower($5))
AND   ($6::text IS NULL OR a.request_tag = $6)";

    private const string PageSql = @"
SELECT a.collection_id, a.event_time, a.server_id, COALESCE(sv.display_name, a.server_name), a.identity_id,
       COALESCE(i.principal_name, a.session_login_name), a.event_type, a.database_name, a.client_app_name, a.client_host_name,
       a.request_tag, a.object_name, a.statement_text, a.row_count, a.duration_microseconds" + From + @"
AND   ($7::timestamp IS NULL OR (a.event_time, a.collection_id) < ($7, $8))
ORDER BY a.event_time DESC, a.collection_id DESC
LIMIT $9";

    private const string SummarySql = @"
SELECT a.identity_id, max(COALESCE(i.principal_name, a.session_login_name)), count(*), min(a.event_time), max(a.event_time),
       COALESCE(array_agg(DISTINCT a.database_name) FILTER (WHERE a.database_name IS NOT NULL), ARRAY[]::text[])" + From + @"
GROUP BY a.identity_id
ORDER BY 3 DESC, 1";

    /// <summary>The newest rows first. With <paramref name="before"/>, only the ones after it in that order.</summary>
    public static async Task<IReadOnlyList<AgentActivityRow>> ReadPageAsync(
        NpgsqlDataSource store, AgentActivityFilter filter, AgentActivityCursor? before, int limit, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = Command(store, PageSql, filter, timeoutSeconds);
        command.Parameters.Add(Parameter(before is null ? null : Naive(before.EventTimeUtc), NpgsqlDbType.Timestamp));
        command.Parameters.Add(Parameter(before?.ActivityId, NpgsqlDbType.Bigint));
        command.Parameters.AddWithValue(limit);
        var rows = new List<AgentActivityRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new AgentActivityRow(
                reader.GetInt64(0), Utc(reader.GetDateTime(1)), reader.GetInt32(2), reader.GetString(3), reader.GetInt64(4), Text(reader, 5), reader.GetString(6),
                Text(reader, 7), Text(reader, 8), Text(reader, 9), Text(reader, 10), Text(reader, 11), Text(reader, 12),
                reader.IsDBNull(13) ? null : reader.GetInt64(13), reader.IsDBNull(14) ? null : reader.GetInt64(14)));
        }

        return rows;
    }

    /// <summary>One line per identity, the busiest first.</summary>
    public static async Task<IReadOnlyList<AgentActivitySummary>> ReadSummaryAsync(
        NpgsqlDataSource store, AgentActivityFilter filter, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = Command(store, SummarySql, filter, timeoutSeconds);
        var identities = new List<AgentActivitySummary>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            identities.Add(new AgentActivitySummary(
                reader.GetInt64(0), Text(reader, 1), reader.GetInt64(2), Utc(reader.GetDateTime(3)), Utc(reader.GetDateTime(4)), reader.GetFieldValue<string[]>(5)));
        }

        return identities;
    }

    /// <summary>What an empty read says before anything about coverage. <paramref name="endsNow"/> is for a window that ends at the read,
    /// which needs no end time in its text (#14135).</summary>
    public static string NothingStoredText(AgentActivityFilter filter, bool olderThanCursor = false, bool endsNow = false) =>
        $"No agent activity{(olderThanCursor ? " older than before" : "")} is stored"
        + (filter.IdentityId is { } id ? $" for identity {id}" : "")
        + (filter.PrincipalName is { } name ? $" for principal {name}" : "")
        + (filter.RequestTag is { } tag ? $" with request tag {tag}" : "")
        + (endsNow ? $" in the last {Length(filter.EndUtc - filter.StartUtc)}"
            : $" in the {(filter.EndUtc - filter.StartUtc).TotalHours:0} hours ending {McpHelpers.FormatUtcInstant(filter.EndUtc)}");

    private static string Length(TimeSpan window) => Math.Round(window.TotalHours) switch
    {
        1 => "hour",
        24 => "day",
        var hours when hours > 0 && hours % 24 == 0 => $"{hours / 24:0} days",
        var hours => $"{hours:0} hours",
    };

    private static NpgsqlCommand Command(NpgsqlDataSource store, string sql, AgentActivityFilter filter, int timeoutSeconds)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(filter);
        var command = store.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(Parameter(filter.ServerId, NpgsqlDbType.Integer));
        command.Parameters.Add(Parameter(Naive(filter.StartUtc), NpgsqlDbType.Timestamp));
        command.Parameters.Add(Parameter(Naive(filter.EndUtc), NpgsqlDbType.Timestamp));
        command.Parameters.Add(Parameter(filter.IdentityId, NpgsqlDbType.Bigint));
        command.Parameters.Add(Parameter(filter.PrincipalName, NpgsqlDbType.Text));
        command.Parameters.Add(Parameter(filter.RequestTag, NpgsqlDbType.Text));
        return command;
    }

    private static string? Text(NpgsqlDataReader reader, int column) => reader.IsDBNull(column) ? null : reader.GetString(column);

    private static NpgsqlParameter Parameter(object? value, NpgsqlDbType type) => new() { Value = value ?? DBNull.Value, NpgsqlDbType = type };

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
