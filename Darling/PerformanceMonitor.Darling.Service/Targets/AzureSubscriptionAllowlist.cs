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
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Which Azure subscriptions the service may read Azure Monitor metrics from (#12299). The list comes from darling.json: the
/// <c>azureMonitor.allowedAzureSubscriptions</c> setting plus the subscription of the <c>azureResourceId</c> of every <c>servers[]</c> entry.
/// A resource id saved from the web or MCP is accepted only when its subscription is on the list, so an editor cannot point the service at any
/// resource its credential can read (the service never reads the resource to prove ownership). Entries are subscription guids, compared
/// without case. <see cref="Empty"/> allows none. The twin of <see cref="AwsRoleAllowlist"/>: read once at start, <see cref="Current"/> set
/// once by the worker, and tests pass a list to the overloads.
/// </summary>
public sealed class AzureSubscriptionAllowlist
{
    /// <summary>The error text for an entry that is not a subscription guid.</summary>
    public const string InvalidEntryMessage = "Each entry must be an Azure subscription id (a guid), such as 00000000-0000-0000-0000-000000000000.";

    private static readonly Regex GuidPattern = new(
        @"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase, TimeSpan.FromSeconds(1));

    private readonly HashSet<string> _subscriptions;

    private AzureSubscriptionAllowlist(HashSet<string> subscriptions) => _subscriptions = subscriptions;

    /// <summary>A list that allows no subscription.</summary>
    public static AzureSubscriptionAllowlist Empty { get; } = new(new HashSet<string>(StringComparer.Ordinal));

    private static volatile AzureSubscriptionAllowlist _current = Empty;

    /// <summary>The list in use. It starts as <see cref="Empty"/> until the worker sets it at start.</summary>
    public static AzureSubscriptionAllowlist Current
    {
        get => _current;
        internal set => _current = value ?? throw new ArgumentNullException(nameof(value));
    }

    /// <summary>How many subscriptions the list holds.</summary>
    public int Count => _subscriptions.Count;

    /// <summary>The error text for one entry that is not usable, or null when it is a subscription guid. A blank entry is an error.</summary>
    public static string? ValidateEntry(string? entry)
    {
        var value = AzureResourceSettings.Normalize(entry);
        return value is not null && GuidPattern.IsMatch(value) ? null : InvalidEntryMessage;
    }

    /// <summary>Builds a list from entries. Each is trimmed, a blank or unusable one is dropped (darling.json validation refuses it at load), and a repeat is counted once.</summary>
    public static AzureSubscriptionAllowlist From(IEnumerable<string?>? entries)
    {
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var raw in entries ?? Array.Empty<string?>())
        {
            var value = AzureResourceSettings.Normalize(raw);
            if (value is not null && ValidateEntry(value) is null)
            {
                set.Add(value.ToLowerInvariant());
            }
        }

        return set.Count == 0 ? Empty : new AzureSubscriptionAllowlist(set);
    }

    /// <summary>
    /// The list darling.json makes: <c>azureMonitor.allowedAzureSubscriptions</c> plus the subscription of the <c>azureResourceId</c> of every
    /// <c>servers[]</c> entry, so a server written in the file runs without being listed twice.
    /// </summary>
    public static AzureSubscriptionAllowlist FromConfig(DarlingConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        var entries = new List<string?>();
        if (config.AzureMonitor?.AllowedAzureSubscriptions is not null)
        {
            entries.AddRange(config.AzureMonitor.AllowedAzureSubscriptions);
        }

        if (config.Servers is not null)
        {
            entries.AddRange(config.Servers.Where(s => s is not null)
                .Select(s => AzureResourceSettings.SubscriptionOf(AzureResourceSettings.Normalize(s.AzureResourceId))));
        }

        return From(entries);
    }

    /// <summary>True when the subscription of <paramref name="resourceId"/> is on this list. A blank, malformed or null id is never allowed.</summary>
    public bool IsAllowed(string? resourceId)
    {
        var subscription = AzureResourceSettings.SubscriptionOf(AzureResourceSettings.Normalize(resourceId));
        return subscription is not null && _subscriptions.Contains(subscription);
    }

    /// <summary><see cref="IsAllowed(string?)"/> against <see cref="Current"/>.</summary>
    public static bool IsAllowedNow(string? resourceId) => Current.IsAllowed(resourceId);
}
