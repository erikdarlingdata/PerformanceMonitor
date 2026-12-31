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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One enabled row from the servers registry — the name matcher's pure input (#6390). It lives in Storage so the
/// service's resolver and the Viewer match a name against the same rows by the same rule. <c>AddedUtc</c> is the row's <c>created_date</c>,
/// or null when the caller did not read it (#13185).</summary>
internal sealed record RegisteredServer(int ServerId, string ServerName, string? DisplayName, DateTime? AddedUtc = null);

/// <summary>
/// What the server-name resolver does with a name that is one server's storage name AND a different server's display name
/// (#6230). A write by a typed name picks <see cref="Refuse"/>. A read, and an action of a web page, picks <see cref="StoredNameWins"/>.
/// </summary>
internal enum NameClash
{
    /// <summary>Answer ambiguous with both servers listed, so a write never silently lands on one of two servers its name matches.
    /// Every tool that changes state uses this.</summary>
    Refuse = 0,

    /// <summary>The exact stored name (any case, trimmed) wins over another server's display name, as it did before #6230 (#5633), so a
    /// saved Custom View scope and a read tool that was given the stored name keep working.
    /// A web page's action uses it too: the page sends the stored name of the server it shows (#14262).</summary>
    StoredNameWins = 1,
}

/// <summary>The registry rows a name answers to, and which tier matched them: <c>exact</c>, <c>partial</c> or <c>none</c>.</summary>
internal sealed record ServerNameMatch(IReadOnlyList<RegisteredServer> Candidates, string MatchedBy);

/// <summary>
/// The store-row name match the service's server resolver and the Viewer share (#6390 S2b): a pure function over the registry
/// rows, with no store read, no peer lookup and no response envelope. The service keeps its refusals (the
/// <c>invalid</c> envelope, the miss listing, the peer disclosure) and calls this for the match and the ambiguity sentence.
/// </summary>
internal static class ServerNameMatcher
{
    /// <summary>
    /// The registry rows a name answers to, the one rule every read tool (through the service's server resolver),
    /// <c>remove_server</c> and <c>mute_analysis_finding</c> match with. Each caller refuses a count other than one. Only the
    /// read tools pass <paramref name="storageNameIgnoresCase"/>, to take the storage name in another case.
    ///
    /// <para>Never take the FIRST partial match: Azure SQL databases on one server have storage names (<c>host:database</c>)
    /// that all contain the host, so a read or a delete would hit the wrong one. A unique partial is accepted.</para>
    ///
    /// <para>Exact matches are all collected: <c>display_name</c> is not unique, so two can answer ambiguous.</para>
    ///
    /// <para>An exact storage name breaks that tie, and only that (#4734), because a sibling can share its display name. The
    /// tier is narrow since this rule also picks what a delete removes: the storage name only, case-SENSITIVE, and
    /// anything but exactly one registration falls through to the matching above.</para>
    ///
    /// <para>A storage name that is also the display name of a different host (a colon-suffixed sibling, or the same
    /// name in another case, #6230) follows <paramref name="nameClash"/>.
    /// <see cref="NameClash.Refuse"/> (default, every state-changing tool) answers ambiguous, so a write never picks one of
    /// two servers. <see cref="NameClash.StoredNameWins"/> is for reads and web page actions (#5633, #14262), so saved Custom View scopes keep working.</para>
    /// </summary>
    internal static ServerNameMatch Match(
        IReadOnlyList<RegisteredServer> servers, string serverName, bool storageNameIgnoresCase = false,
        NameClash nameClash = NameClash.Refuse)
    {
        var name = (serverName ?? string.Empty).Trim();
        if (name.Length == 0)
        {
            return new ServerNameMatch(Array.Empty<RegisteredServer>(), "none");
        }

        /* The storage name is the one key that is unique, so a single match on it picks that registration: exact case
           first (a candidate's own `server` value picks it even beside a registration whose name differs only in
           case), then, for a read only, ignoring case. Anything other than one match falls through to the tiers
           below. */
        var comparisons = storageNameIgnoresCase
            ? new[] { StringComparison.Ordinal, StringComparison.OrdinalIgnoreCase }
            : new[] { StringComparison.Ordinal };
        foreach (var comparison in comparisons)
        {
            var byStorageName = servers
                .Where(s => string.Equals(s.ServerName, name, comparison))
                .ToList();
            if (byStorageName.Count == 1)
            {
                /* A name that is this registration's storage name AND a different, unrelated registration's display
                   name names two servers, so it answers with both and the caller picks one by storage name. A registration
                   of the same host does not count: its storage name continues with a colon (the read-only and per-database
                   registrations that share the machine name as their display name, #4734) or differs only in case (its
                   display name is its own storage name). */
                var only = byStorageName[0];
                var sharedDisplayName = nameClash == NameClash.StoredNameWins
                    ? new List<RegisteredServer>()
                    : servers
                    .Where(s => !ReferenceEquals(s, only)
                             && s.ServerId != only.ServerId
                             && string.Equals(s.DisplayName, name, StringComparison.OrdinalIgnoreCase)
                             && !string.Equals(s.ServerName, only.ServerName, StringComparison.OrdinalIgnoreCase)
                             && !s.ServerName.StartsWith(only.ServerName + ":", StringComparison.OrdinalIgnoreCase))
                    .ToList();
                if (sharedDisplayName.Count > 0)
                {
                    sharedDisplayName.Insert(0, only);
                    return new ServerNameMatch(sharedDisplayName, "exact");
                }

                return new ServerNameMatch(byStorageName, "exact");
            }
        }

        var exact = servers
            .Where(s => string.Equals(s.ServerName, name, StringComparison.OrdinalIgnoreCase)
                     || string.Equals(s.DisplayName, name, StringComparison.OrdinalIgnoreCase))
            .ToList();
        if (exact.Count > 0)
        {
            return new ServerNameMatch(exact, "exact");
        }

        var partial = servers
            .Where(s => s.ServerName.Contains(name, StringComparison.OrdinalIgnoreCase)
                     || (s.DisplayName?.Contains(name, StringComparison.OrdinalIgnoreCase) ?? false))
            .ToList();

        return new ServerNameMatch(partial, partial.Count == 0 ? "none" : "partial");
    }

    /// <summary>
    /// The stored name of the server a saved scope entry means: the entry itself when it is a stored name in any case, else the one
    /// server that has it as display name. Null when no server or several answer to it. A partial name is never taken.
    /// </summary>
    internal static string? StoredNameOf(IReadOnlyList<RegisteredServer> servers, string entry)
    {
        var stored = servers.Where(s => string.Equals(s.ServerName, entry, StringComparison.OrdinalIgnoreCase)).ToList();
        if (stored.Count > 0)
        {
            return (stored.Find(s => string.Equals(s.ServerName, entry, StringComparison.Ordinal)) ?? stored[0]).ServerName;
        }

        var match = Match(servers, entry, storageNameIgnoresCase: true, nameClash: NameClash.StoredNameWins);
        return match.MatchedBy == "exact" && match.Candidates.Count == 1 ? match.Candidates[0].ServerName : null;
    }

    /// <summary>
    /// The sentence a read answers when a name matches more than one server: how many, whether they share the name exactly or
    /// only as part of their names, and the candidates listed (<see cref="ListCandidates"/>) so the caller can pass one back.
    /// <paramref name="match"/> must hold two or more candidates.
    /// </summary>
    internal static string AmbiguitySentence(string serverName, ServerNameMatch match) =>
        $"'{serverName.Trim()}' matches {match.Candidates.Count} monitored servers" +
        (match.MatchedBy == "exact" ? " (several registrations share that name)" : " (as part of their names)") +
        ". Pass one server's full name from this list:\n" + ListCandidates(match.Candidates);

    /// <summary>
    /// The servers a name answers to, one per line: the storage name, which is unique and is the value a caller
    /// passes back to select exactly that server, and the display name beside it when it differs.
    /// </summary>
    internal static string ListCandidates(IReadOnlyList<RegisteredServer> candidates) =>
        string.Join("\n", candidates.Select(c =>
            string.IsNullOrEmpty(c.DisplayName) || c.DisplayName == c.ServerName
                ? c.ServerName
                : $"{c.ServerName} ({c.DisplayName})"));
}
