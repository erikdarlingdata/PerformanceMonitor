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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The Google Cloud projects whose metrics the service may read (#13213). A server's Google resource name is accepted only when its project
/// is listed, so an editor cannot point the service at any resource its credential can read. <see cref="Empty"/> allows none.
/// The twin of <see cref="AzureSubscriptionAllowlist"/>.
/// </summary>
public sealed class GoogleProjectAllowlist
{
    /// <summary>The error text for an entry that is not a project id.</summary>
    public const string InvalidEntryMessage = "Each entry must be a Google Cloud project id, such as my-project-123. A project number is not accepted.";

    private readonly HashSet<string> _projects;

    private GoogleProjectAllowlist(HashSet<string> projects) => _projects = projects;

    /// <summary>A list that allows no project.</summary>
    public static GoogleProjectAllowlist Empty { get; } = new(new HashSet<string>(StringComparer.Ordinal));

    private static volatile GoogleProjectAllowlist _current = Empty;

    /// <summary>The list in use. It starts as <see cref="Empty"/> until the worker sets it at start.</summary>
    public static GoogleProjectAllowlist Current
    {
        get => _current;
        internal set => _current = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>How many projects the list holds.</summary>
    public int Count => _projects.Count;

    /// <summary>The error text for one entry that is not usable, or null when it is a project id. A blank entry is an error.</summary>
    public static string? ValidateEntry(string? entry) => GoogleResourceSettings.IsProjectId(entry?.Trim()) ? null : InvalidEntryMessage;

    /// <summary>Builds a list from entries. An unusable one is dropped, because darling.json validation refuses it at load.</summary>
    public static GoogleProjectAllowlist From(IEnumerable<string?>? entries)
    {
        var set = (entries ?? []).Select(e => e?.Trim()).Where(GoogleResourceSettings.IsProjectId).Select(e => e!).ToHashSet(StringComparer.Ordinal);
        return set.Count == 0 ? Empty : new GoogleProjectAllowlist(set);
    }

    /// <summary>
    /// The list darling.json makes: <c>googleCloud.allowedProjects</c> plus the project of the <c>googleResourceName</c> of every
    /// <c>servers[]</c> entry, so a server written in the file runs without being listed twice.
    /// </summary>
    public static GoogleProjectAllowlist FromConfig(DarlingConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        return From([
            .. config.GoogleCloud.AllowedProjects ?? [],
            .. (config.Servers ?? []).Where(s => s is not null).Select(s => GoogleResourceSettings.ProjectOf(s.GoogleResourceName)),
        ]);
    }

    /// <summary>True when the project of <paramref name="resourceName"/> is on this list. A blank, malformed or null name is never allowed.</summary>
    public bool IsAllowed(string? resourceName) => GoogleResourceSettings.ProjectOf(resourceName) is { } project && _projects.Contains(project);
}
