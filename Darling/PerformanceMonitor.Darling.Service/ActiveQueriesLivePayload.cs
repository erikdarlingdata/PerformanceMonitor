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
/// Builds the <c>result_json</c> a <c>fetch_active_queries</c> command reports to the viewer: a live DMV snapshot of the running
/// requests, shredded by <see cref="QuerySnapshotsCollector"/> into its <see cref="QuerySnapshotsCollector.Row"/> shape, so the
/// viewer renders them in the same grid as stored rows.
///
/// <para>Pure, so a unit test pins the wire contract without a SQL Server: serialize here and assert
/// <c>ViewerDataService.ParseActiveQueriesLiveResult</c> reconstructs the rows. Rows serialize whole and the viewer parses
/// case-insensitively. <c>fetchedAtUtc</c> lets the viewer stamp each row's "collected" time, since the DMV row has none.</para>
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
    /// <c>{"success":true,"fetchedAtUtc":"…","rows":[ …one object per running request… ]}</c>.
    /// </summary>
    public static string Serialize(IReadOnlyList<QuerySnapshotsCollector.Row> rows, DateTime fetchedAtUtc)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return JsonSerializer.Serialize(new
        {
            success = true,
            fetchedAtUtc,
            rows,
        }, s_options);
    }
}
