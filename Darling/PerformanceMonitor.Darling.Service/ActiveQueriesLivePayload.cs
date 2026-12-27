/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Builds a <c>fetch_active_queries</c> command's <c>result_json</c>: a live DMV snapshot in
/// <see cref="QuerySnapshotsCollector.Row"/> shape, so the viewer uses the same grid as stored rows.
/// <para>Pure, so the wire contract is unit-testable against <c>ViewerDataService.ParseActiveQueriesLiveResult</c>.
/// <c>fetchedAtUtc</c> stamps each row's "collected" time, since the DMV row has none.</para>
/// </summary>
public static class ActiveQueriesLivePayload
{
    private static readonly JsonSerializerOptions s_options = new()
    {
        /* No naming policy — the row properties serialize as PascalCase and the viewer parses
           case-insensitively, so the two ends never depend on a shared policy setting. */
    };

    /// <summary>
    /// Serializes the live snapshot rows into the command's <c>result_json</c>:
    /// <c>{"success":true,"fetchedAtUtc":"…","rows":[ …one object per running request… ]}</c>,
    /// with a <c>note</c> when some databases of an Azure SQL Database server were not read (#13661).
    /// </summary>
    public static string Serialize(IReadOnlyList<QuerySnapshotsCollector.Row> rows, DateTime fetchedAtUtc, string? note = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (note is not null)
        {
            return JsonSerializer.Serialize(new { success = true, fetchedAtUtc, note, rows }, s_options);
        }

        return JsonSerializer.Serialize(new
        {
            success = true,
            fetchedAtUtc,
            rows,
        }, s_options);
    }
}
