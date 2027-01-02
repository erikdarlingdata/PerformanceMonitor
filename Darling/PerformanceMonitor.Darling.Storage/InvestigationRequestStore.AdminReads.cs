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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>A request's state and close columns, as the investigation admin tools (#6400) report the row before and after a close.</summary>
public sealed record InvestigationRequestCloseState(Guid RequestId, string State, DateTime? ClosedAt, string? ClosedBy, string? ClosedReason);

/// <summary>A note's decision columns, as the investigation admin tools (#6400) report the row before and after a decision.</summary>
public sealed record InvestigationNoteState(
    long NoteId, string State, string Author, DateTime? DecidedAt, string? DecidedBy, DateTime? ExpiresAt, int? ServerId, string? MetricName);

/// <summary>One row of the all-notes list (#12805).</summary>
public sealed record InvestigationNoteListRow(
    long NoteId, int? ServerId, string? ServerName, string? MetricName, string NoteText, string Author, Guid? SourceRequestId,
    string State, DateTime CreatedAtUtc, DateTime ExpiresAtUtc, string? DecidedBy, string? Family, string? StoryPathHash);

public sealed partial class InvestigationRequestStore
{
    /// <summary>One request's state and close columns, or null when there is no such request.</summary>
    public async Task<InvestigationRequestCloseState?> ReadRequestCloseStateAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null,
            "SELECT state, closed_at, closed_by, closed_reason FROM config.investigation_requests WHERE request_id = $1", P(requestId));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new InvestigationRequestCloseState(
            requestId,
            reader.GetString(0),
            reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3));
    }

    /// <summary>One note's decision columns, or null when there is no such note.</summary>
    public async Task<InvestigationNoteState?> ReadNoteStateAsync(long noteId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null,
            "SELECT state, author, decided_at, decided_by, expires_at, server_id, metric_name FROM config.investigation_notes WHERE note_id = $1", P(noteId));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new InvestigationNoteState(
            noteId,
            reader.GetString(0),
            reader.GetString(1),
            reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(5) ? null : reader.GetInt32(5),
            reader.IsDBNull(6) ? null : reader.GetString(6));
    }

    /// <summary>The close reason and the report's verdict of each of these requests (#12805): the web page's list columns and pane head.</summary>
    public async Task<IReadOnlyDictionary<Guid, (string? Verdict, string? ClosedReason)>> ReadRequestExtrasAsync(
        Guid[] requestIds, CancellationToken cancellationToken = default)
    {
        var extras = new Dictionary<Guid, (string?, string?)>();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null,
            "SELECT r.request_id, (SELECT p.verdict FROM config.investigation_reports AS p WHERE p.request_id = r.request_id), r.closed_reason " +
            "FROM config.investigation_requests AS r WHERE r.request_id = ANY($1)", P(requestIds));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            extras[reader.GetGuid(0)] = (reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2));
        }

        return extras;
    }

    /// <summary>The alerts that opened or joined one request, oldest first (#12805), as the Viewer's Alerts grid lists them.</summary>
    public async Task<IReadOnlyList<(DateTime AlertTime, string MetricName)>> ReadRequestAlertListAsync(
        Guid requestId, CancellationToken cancellationToken = default)
    {
        var alerts = new List<(DateTime, string)>();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null,
            "SELECT alert_time, metric_name FROM config.investigation_request_alerts WHERE request_id = $1 " +
            "ORDER BY alert_time, request_alert_id LIMIT 200", P(requestId));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            alerts.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetString(1)));
        }

        return alerts;
    }

    /// <summary>Every note, pending first then newest (#12805): the web twin of the Viewer's notes list. A pending note past its expiry
    /// has the state <c>expired</c>.</summary>
    public async Task<IReadOnlyList<InvestigationNoteListRow>> ListAllNotesAsync(int limit, CancellationToken cancellationToken = default)
    {
        var rows = new List<InvestigationNoteListRow>();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null,
            "SELECT n.note_id, n.server_id, s.server_name, n.metric_name, n.note_text, n.author, n.source_request_id, e.state, " +
            "n.created_at, n.expires_at, n.decided_by, r.family, n.story_path_hash " +
            "FROM config.investigation_notes AS n LEFT JOIN collect.servers AS s ON s.server_id = n.server_id " +
            "LEFT JOIN config.investigation_requests AS r ON r.request_id = n.source_request_id " +
            "CROSS JOIN LATERAL (SELECT CASE WHEN n.state = 'pending' AND n.expires_at <= now() THEN 'expired' ELSE n.state END AS state) AS e " +
            "ORDER BY (e.state = 'pending') DESC, n.created_at DESC, n.note_id DESC LIMIT $1", P(limit));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new InvestigationNoteListRow(
                reader.GetInt64(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetGuid(6),
                reader.GetString(7),
                DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.IsDBNull(12) ? null : reader.GetString(12)));
        }

        return rows;
    }
}
