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
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #13771: the last pass that read the server's present state and found nothing, as the <c>analysis_state</c> row holds it. Such a pass stores no
/// finding, so the findings up to its time no longer describe the server. The row's message says it: empty for an all-clear, a note that ends in
/// <see cref="NoteMark"/> otherwise. NULL and an unmarked message (a pass with findings, a window nothing watched, an older service) say nothing about it.
/// </summary>
public static class QuietPass
{
    /// <summary>Ends the note of a quiet pass. A trailing space, because an older Viewer shows the message as it is.</summary>
    public const string NoteMark = " ";

    /// <summary>The server's analysis-state row.</summary>
    public const string StateSql = @"
SELECT insufficient_data, message, analysis_time
FROM analysis_state
WHERE server_id = $1";

    /// <summary>The message a quiet pass stores for its note, null being an all-clear.</summary>
    public static string MessageFor(string? note) => string.IsNullOrWhiteSpace(note) ? string.Empty : note.TrimEnd() + NoteMark;

    /// <summary>Whether a stored row is one of a quiet pass, so its time is that pass's.</summary>
    public static bool IsQuiet(bool insufficientData, string? message) =>
        !insufficientData && message is not null && (message.Length == 0 || message.EndsWith(NoteMark, StringComparison.Ordinal));

    /// <summary>Whether a finding still describes the server: it is newer than the quiet pass, or there is none. Repeated-statement findings
    /// written after the pass (#3467) stay by the same rule.</summary>
    public static bool Stands(AnalysisFinding finding, DateTime? quietPassUtc)
    {
        ArgumentNullException.ThrowIfNull(finding);
        return quietPassUtc is not { } quiet || finding.AnalysisTime > quiet;
    }

    /// <summary>The time of the quiet pass the server's row holds, or null. A failed read throws.</summary>
    public static async Task<DateTime?> ReadTimeAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(StateSql);
        command.CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            && IsQuiet(reader.GetBoolean(0), reader.IsDBNull(1) ? null : reader.GetString(1))
            ? DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)
            : null;
    }
}
