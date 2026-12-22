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
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The dedup fingerprint and involved-objects list on an <see cref="AlertIncident"/> (#1140). Automation matches on the
/// fingerprint to collapse recurrences, so it hashes only stable identity members, never volatile values.
/// </summary>
public static class AlertFingerprint
{
    /// <summary>Incident-type tags hashed into the key so the same objects under different incident
    /// kinds (a deadlock vs a blocking chain on the same table) never collide.</summary>
    public const string Deadlock = "deadlock";
    public const string Blocking = "blocking";
    public const string Query = "query";
    public const string Job = "job";
    public const string Disk = "disk";
    public const string Database = "database";
    /// <summary>A report server report (#1119): the natural key is the catalog database and the report's path.</summary>
    public const string Report = "report";

    private static readonly Regex s_whitespace = new(@"\s+", RegexOptions.Compiled);

    /// <summary>
    /// Builds an incident from the set of fully-qualified objects it involves. The fingerprint hashes
    /// (serverName, incidentType, sorted-distinct-normalized objects). <see cref="AlertIncident.InvolvedObjects"/>
    /// keeps the original casing for display. Returns <c>null</c> when no usable object remains.
    /// </summary>
    public static AlertIncident? ForObjects(
        string serverName,
        string incidentType,
        IEnumerable<string> objects,
        int occurrenceCount = 1,
        string? waitRange = null)
    {
        // Dedup case-insensitively by normalized form, keep the first original casing for display,
        // order by normalized form so both the hash input and the display list are stable.
        var byNormalized = new SortedDictionary<string, string>(StringComparer.Ordinal);
        if (objects is not null)
        {
            foreach (var o in objects)
            {
                var normalized = Normalize(o);
                if (normalized.Length == 0)
                    continue;
                if (!byNormalized.ContainsKey(normalized))
                    byNormalized[normalized] = (o ?? string.Empty).Trim();
            }
        }

        if (byNormalized.Count == 0)
            return null;

        var key = Hash(BuildInput(serverName, incidentType, byNormalized.Keys));
        return new AlertIncident(key, byNormalized.Values.ToList(), occurrenceCount, waitRange);
    }

    /// <summary>
    /// Builds an incident from a single natural key (a query_hash, job name, mount point, or a
    /// "database:object_id" fallback). <paramref name="displayObjects"/> are shown but do not affect the key.
    /// Returns <c>null</c> when the key is blank.
    /// </summary>
    public static AlertIncident? ForKey(
        string serverName,
        string incidentType,
        string naturalKey,
        IReadOnlyList<string>? displayObjects = null,
        int occurrenceCount = 1,
        string? waitRange = null,
        /* #2361: the incident's database scope. Optional because most fingerprint kinds are not
           database-scoped -- a disk or a job is not -- and a caller that has no database says so by omission
           rather than by passing an empty string that would read as "no database" downstream. */
        string? database = null)
    {
        var normalized = Normalize(naturalKey);
        if (normalized.Length == 0)
            return null;

        var key = Hash(BuildInput(serverName, incidentType, new[] { normalized }));
        return new AlertIncident(
            key, displayObjects ?? Array.Empty<string>(), occurrenceCount, waitRange,
            Database: string.IsNullOrWhiteSpace(database) ? null : database);
    }

    /// <summary>
    /// The server string hashed into a dedup key: <paramref name="serverName"/>, or <c>name#id</c> when another
    /// registration shares the display name (<paramref name="nameIsShared"/>) and the server has a store id.
    /// <para>Display names are not unique (blank names on one Azure logical server), so shared ones would merge in a pager.
    /// A unique name keeps its key byte-identical, because changing it re-delivers every live incident.</para>
    /// </summary>
    public static string ServerIdentity(string serverName, int? serverId, bool nameIsShared) =>
        nameIsShared && serverId.HasValue
            ? serverName + "#" + serverId.Value.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : serverName;

    /// <summary>
    /// The display names that more than one registration carries, compared ordinal. The one helper both the
    /// alert path and the MCP <c>dedup_key</c> filter call, so they cannot disagree on which servers get a suffix.
    /// </summary>
    public static IReadOnlySet<string> SharedDisplayNames(IEnumerable<string> displayNames)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var shared = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in displayNames)
        {
            if (name is not null && !seen.Add(name))
            {
                shared.Add(name);
            }
        }

        return shared;
    }

    /// <summary>SHA-256 of <paramref name="input"/> as lowercase hex (64 chars). Public for tests.</summary>
    public static string Hash(string input)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(input ?? string.Empty));
        return Convert.ToHexString(bytes).ToLowerInvariant();
    }

    // serverName | incidentType | identity members. serverName/incidentType are normalized here;
    // members arrive already normalized. The server scope makes the same object name on two
    // instances two distinct incidents; the type tag separates deadlock from blocking.
    private static string BuildInput(string serverName, string incidentType, IEnumerable<string> normalizedMembers)
    {
        var sb = new StringBuilder();
        sb.Append(Normalize(serverName)).Append('|').Append(Normalize(incidentType));
        foreach (var member in normalizedMembers)
            sb.Append('|').Append(member);
        return sb.ToString();
    }

    // Trim, collapse internal whitespace runs to a single space, lower-invariant. Stable identity
    // at the cost of merging names that differ only by case (accepted; see plan SS9 Q3).
    private static string Normalize(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return string.Empty;
        return s_whitespace.Replace(value.Trim(), " ").ToLowerInvariant();
    }
}
