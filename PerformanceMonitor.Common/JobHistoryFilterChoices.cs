/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The Job History Server and Category drop-down choices (#5703), shared by the Darling viewer and Lite. No WPF.
/// <para>The lists only grow, because a Status or Category filter or the row cap would otherwise drop a quiet
/// server or category for good. Each refresh merges what is offered, what is known without reading runs, and the
/// rows just read. Rows win on a renamed server or a Category spelling. Servers sort by name with the default
/// comparer, Categories ignoring case. The selected choice is always kept.</para>
/// </summary>
public static class JobHistoryFilterChoices
{
    /// <summary>One Server choice: the server's id and the name the drop-down shows.</summary>
    public readonly record struct ServerChoice(int ServerId, string ServerName);

    /// <summary>
    /// The Server choices, ordered by name. <paramref name="offered"/> is what the drop-down holds now, <paramref name="known"/> the
    /// monitored servers, <paramref name="rows"/> the servers of the rows just read. A later source's name replaces an earlier
    /// one's for the same id, a server with no name is ignored, and <paramref name="selected"/> is kept even when no source names it.
    /// </summary>
    public static List<ServerChoice> MergeServers(
        IEnumerable<ServerChoice> offered, IEnumerable<ServerChoice> known, IEnumerable<ServerChoice> rows, ServerChoice? selected = null)
    {
        ArgumentNullException.ThrowIfNull(offered);
        ArgumentNullException.ThrowIfNull(known);
        ArgumentNullException.ThrowIfNull(rows);

        var byId = new Dictionary<int, string>();
        foreach (var choice in offered.Concat(known).Concat(rows))
        {
            if (!string.IsNullOrEmpty(choice.ServerName))
            {
                byId[choice.ServerId] = choice.ServerName;
            }
        }

        if (selected is { } keep && !byId.ContainsKey(keep.ServerId) && !string.IsNullOrEmpty(keep.ServerName))
        {
            byId[keep.ServerId] = keep.ServerName;
        }

        return byId
            .Select(p => new ServerChoice(p.Key, p.Value))
            .OrderBy(c => c.ServerName)
            .ThenBy(c => c.ServerId)
            .ToList();
    }

    /// <summary>What the drop-down shows for each choice (#14110): its name, with the server's address when another choice or another
    /// server in <paramref name="registered"/> has that name too.</summary>
    public static IReadOnlyList<string> ServerLabels(
        IReadOnlyList<ServerChoice> servers, IReadOnlyDictionary<int, (string Name, string Address)>? registered)
    {
        ArgumentNullException.ThrowIfNull(servers);

        var offered = servers.Select(s => s.ServerId).ToHashSet();
        var others = registered?.Where(r => !offered.Contains(r.Key)).Select(r => r.Value) ?? [];
        return ServerPickerLabels.Of(
            [.. servers.Select(s => (s.ServerName, registered?.GetValueOrDefault(s.ServerId).Address ?? string.Empty)), .. others])
            .Take(servers.Count).ToList();
    }

    /// <summary>
    /// The Category choices, ordered and distinct ignoring case (the filter matches exactly, ignoring case, so two spellings are
    /// one choice). The first spelling seen wins, in the order rows, known, offered. Empty names are ignored.
    /// <paramref name="selected"/> is kept even when no source names it.
    /// </summary>
    public static List<string> MergeCategories(
        IEnumerable<string?> offered, IEnumerable<string?> known, IEnumerable<string?> rows, string? selected = null)
    {
        ArgumentNullException.ThrowIfNull(offered);
        ArgumentNullException.ThrowIfNull(known);
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Concat(known).Concat(offered).Append(selected)
            .Where(c => !string.IsNullOrEmpty(c))
            .Select(c => c!)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(c => c, StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    /// <summary>The empty grid's text (#13537): with a status or category filter set, other jobs can have run.</summary>
    public static string NoRunsText(bool filtered) =>
        filtered ? "No job runs match these filters in this window." : "No job runs recorded in this window.";

    /// <summary>The Server filter the read takes: null for the "All" entry (index 0, or no usable tag), else the server id in the tag.</summary>
    public static int? ServerFilter(int selectedIndex, string? tag) =>
        selectedIndex > 0 && int.TryParse(tag, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id) ? id : null;

    /// <summary>The Status filter the read takes: null for the "All" entry, else the <c>sysjobhistory</c> code in the tag.</summary>
    public static int? StatusFilter(int selectedIndex, string? tag) =>
        selectedIndex > 0 && int.TryParse(tag, NumberStyles.Integer, CultureInfo.InvariantCulture, out var status) ? status : null;

    /// <summary>The Category filter the read takes: null for the "All" entry (or an empty tag), else the category name in the tag.</summary>
    public static string? CategoryFilter(int selectedIndex, string? tag) =>
        selectedIndex > 0 && !string.IsNullOrEmpty(tag) ? tag : null;
}
