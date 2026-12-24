/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The server-search match rule shared by Lite's Overview and the Viewer's sidebar tree (the web viewer mirrors it in
/// JavaScript). The caller supplies its own fields: the Viewer matches display name, instance name and tag names, Lite
/// the name only, like <see cref="ServerOverviewSort"/>.
/// </summary>
public static class ServerOverviewFilter
{
    /// <summary>
    /// The line both apps show when a search matched no Overview card (#5352), so the Viewer's "all N servers are healthy"
    /// all-clear is never on screen when the search emptied the grid.
    /// </summary>
    public const string NoMatchText = "No server matches the search.";

    /// <summary>
    /// Normalises a raw search-box value: trimmed, with empty/whitespace collapsed to null, the "no filter" sentinel.
    /// </summary>
    public static string? Normalize(string? query) =>
        string.IsNullOrWhiteSpace(query) ? null : query.Trim();

    /// <summary>
    /// True when <paramref name="query"/> matches: an empty/whitespace query matches everything, otherwise a case-insensitive
    /// substring match against any supplied field (null/empty skipped), so "prod" finds "sql-prod-01". The query is trimmed
    /// here too, so a raw box value and a <see cref="Normalize"/>d one behave the same.
    /// </summary>
    public static bool Matches(string? query, params string?[] fields)
    {
        var q = query?.Trim();
        if (string.IsNullOrEmpty(q))
        {
            return true;
        }

        if (fields is null)
        {
            return false;
        }

        foreach (var field in fields)
        {
            if (!string.IsNullOrEmpty(field) &&
                field.Contains(q, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
