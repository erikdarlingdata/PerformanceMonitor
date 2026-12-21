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
using System.Text;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The declared-peer directory (#2339, tier 1): what THIS Darling store covers, and which SIBLING stores cover the rest of the
/// fleet. Pure disclosure: a name and a coverage sentence per peer, with no address, credential or connectivity. A peer is something
/// this server can NAME, never read.
///
/// <para>A fleet split across boxes gives each MCP server an answer over its own store only, so a server monitored by a sibling
/// resolves as not-found, like one NOBODY monitors. Declaring the peers makes the split legible in the MCP instructions, the
/// <c>list_servers</c> read and the server-resolution miss.</para>
///
/// <para>Ambient, not injected: the snapshot is published once from config at startup into a process-wide static. About ninety MCP
/// tool methods resolve a server name through <see cref="DarlingServerResolver"/> with only an <c>NpgsqlDataSource</c> (and the web
/// dashboard reuses them), so threading a peer parameter through them would touch every one to deliver a constant. The value is an
/// IMMUTABLE snapshot behind a volatile field, so a publish is one reference swap. <see cref="Empty"/> is the default: a
/// single-store deployment is unaffected.</para>
///
/// <para>Matching is opt-in and simple. A peer's <c>covers</c> text is prose and is NOT parsed. To name the peer that owns a missed
/// server, a peer may declare <c>matches</c>: plain case-insensitive substrings of its server names (<c>"use1"</c>,
/// <c>"-replica"</c>). No globbing or regex, which would be a config surface with its own bugs. A peer with no <c>matches</c> is
/// still disclosed everywhere but cannot be singled out on a miss, which the miss message says rather than implying the server is
/// unmonitored.</para>
/// </summary>
internal static class DarlingPeerDirectory
{
    /// <summary>One declared sibling store: its name, what it covers in prose, and the optional
    /// server-name substrings that let a miss point at it.</summary>
    internal sealed record Peer(string Name, string Covers, IReadOnlyList<string> Matches)
    {
        /// <summary>
        /// True when <paramref name="serverName"/> falls inside this peer's DECLARED coverage: a case-insensitive substring hit on any
        /// <c>matches</c> entry. False for a peer that declared no patterns, which is "cannot tell", never "not this peer".
        /// </summary>
        public bool CoversServerName(string? serverName) =>
            !string.IsNullOrWhiteSpace(serverName)
            && Matches.Any(m => serverName!.Contains(m, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// The immutable published state: this store's own coverage sentence plus the declared peers, handed around as one value so a
    /// caller cannot read a coverage line that disagrees with its peer list.
    /// </summary>
    internal sealed record Snapshot(string ThisStoreCovers, IReadOnlyList<Peer> Peers, string StoreName = "")
    {
        /// <summary>Nothing declared — the shipped default, and byte-for-byte today's behavior.</summary>
        public static readonly Snapshot Empty = new("", Array.Empty<Peer>());

        /// <summary>True when the operator declared neither a coverage sentence nor any peer.
        /// <see cref="StoreName"/> deliberately does NOT count (#3500): the label exists to name the store
        /// on its own self-alerts, not to disclose a fleet split, so setting it alone must not summon the
        /// Fleet Coverage instructions section or any other peers-declared surface.</summary>
        public bool IsEmpty => string.IsNullOrWhiteSpace(ThisStoreCovers) && Peers.Count == 0;

        /// <summary>The peers whose declared <c>matches</c> cover a name, in declaration order.</summary>
        public IReadOnlyList<Peer> PeersCovering(string? serverName) =>
            Peers.Where(p => p.CoversServerName(serverName)).ToList();
    }

    private static volatile Snapshot s_current = Snapshot.Empty;

    /// <summary>The live snapshot. <see cref="Snapshot.Empty"/> until something publishes.</summary>
    internal static Snapshot Current => s_current;

    /// <summary>
    /// What a <see cref="Publish"/> installed, and why it installed nothing if it refused. One value rather
    /// than a snapshot plus an out-parameter, so a caller cannot take the snapshot and drop the reason.
    /// </summary>
    internal readonly record struct PublishResult(Snapshot Snapshot, IReadOnlyList<string> RefusedProblems)
    {
        /// <summary>True when the config failed validation and NOTHING was published.</summary>
        public bool Refused => RefusedProblems.Count > 0;
    }

    /// <summary>
    /// Publishes the declared coverage from config, returning what was installed so the caller can render the MCP instructions from
    /// the same value. Idempotent: the worker and the MCP host both load darling.json and both publish, because either may reach its
    /// config first.
    ///
    /// <para>Fail-closed HERE, not at the callers (#2339 review). The credential guard in <see cref="DarlingConfig.Validate"/> runs only
    /// in the worker, whose abort is a <c>return</c> from its hosted service, and the MCP host loads its own config copy and never
    /// calls <c>Validate</c>. The MCP host is the path that broadcasts peer text to clients. Validating inside <c>Publish</c> covers
    /// any future publish site, since the ambient snapshot can only be written through here.</para>
    ///
    /// <para>A refusal publishes <see cref="Snapshot.Empty"/>, the WHOLE block and not the valid subset: half a disclosure could state
    /// wrong coverage while the log says the config is broken. The fleet split goes undisclosed until fixed, which the
    /// <c>peer_note</c> already reports ("this server cannot tell those apart"), and the caller logs the problems at CRITICAL.
    /// Leaking a credential is not recoverable, losing disclosure for one restart is.</para>
    /// </summary>
    internal static PublishResult Publish(PeersConfig? config)
    {
        var problems = PeersConfig.Validate(config);
        if (problems.Count > 0)
        {
            s_current = Snapshot.Empty;
            return new PublishResult(Snapshot.Empty, problems);
        }

        s_current = FromConfig(config);
        return new PublishResult(s_current, Array.Empty<string>());
    }

    /// <summary>Resets the ambient snapshot — for tests, which must not leak declared peers into each other.</summary>
    internal static void Reset() => s_current = Snapshot.Empty;

    /// <summary>
    /// Normalizes a config block into a snapshot: trims everything, drops entries with no name and no coverage text (an empty JSON
    /// object is a typo, not a peer), and drops blank match patterns, because an empty pattern is a substring of EVERY name and would
    /// make a peer claim the whole fleet.
    /// </summary>
    internal static Snapshot FromConfig(PeersConfig? config)
    {
        if (config is null)
        {
            return Snapshot.Empty;
        }

        var peers = (config.Stores ?? new List<PeerStoreConfig>())
            .Where(p => p is not null)
            .Select(p => new Peer(
                (p.Name ?? "").Trim(),
                (p.Covers ?? "").Trim(),
                (p.Matches ?? new List<string>())
                    .Where(m => !string.IsNullOrWhiteSpace(m))
                    .Select(m => m.Trim())
                    .ToList()))
            .Where(p => p.Name.Length > 0 || p.Covers.Length > 0)
            .ToList();

        /* storeName rides the same publish so the triage endpoint (#3500) reads the label through the one
           ambient, fail-closed channel the peers block already has, rather than growing a second config
           load: whitespace-only trims to "" here, which every reader treats as "not opted in". */
        return new Snapshot((config.ThisStoreCovers ?? "").Trim(), peers, (config.StoreName ?? "").Trim());
    }

    /// <summary>A peer's one-line disclosure — "name — what it covers", or just whichever half exists.</summary>
    private static string Describe(Peer peer) =>
        peer.Covers.Length == 0 ? peer.Name
        : peer.Name.Length == 0 ? peer.Covers
        : $"{peer.Name}: {peer.Covers}";

    /// <summary>
    /// The MCP-instructions section (#2339): what this store covers, what the siblings cover, and that there is no path from here to
    /// there. "" for an empty snapshot.
    /// </summary>
    internal static string InstructionsSection(Snapshot snapshot)
    {
        if (snapshot.IsEmpty)
        {
            return "";
        }

        var text = new StringBuilder();
        text.Append("## Fleet Coverage: This Store and Its Peers\n\n");
        text.Append(
            "This is ONE Darling store among several, each monitoring a different slice of the fleet from its own " +
            "MCP endpoint and its own server registry. Every tool here answers over THIS store only.");

        if (snapshot.ThisStoreCovers.Length > 0)
        {
            text.Append(" This store covers: ").Append(snapshot.ThisStoreCovers).Append('.');
        }

        if (snapshot.Peers.Count > 0)
        {
            text.Append(" The declared peer stores and what they cover:\n\n");
            foreach (var peer in snapshot.Peers)
            {
                text.Append("- ").Append(Describe(peer)).Append('\n');
            }

            text.Append(
                "\nThere is NO cross-store connectivity: this server cannot read a peer's data, forward a query to " +
                "it, or confirm that a peer is up. The peers are DECLARED here, not contacted. So a server that " +
                "belongs to a peer's coverage must be asked of THAT endpoint: a not-found here is not evidence " +
                "the server is unmonitored, and `list_servers` repeats this list as `peer_fleets` for a client " +
                "that reads tool output rather than these instructions.");
        }

        return text.ToString();
    }

    /// <summary>
    /// The peer half of a server-resolution miss (#2339), appended AFTER the "Could not resolve server. Available servers:" listing,
    /// never replacing it: callers and tests key off that prefix, and the local listing still answers a typo.
    ///
    /// <para>"" when nothing is declared. The "no peers declared" disclosure lives on <c>list_servers</c>, where an agent builds its
    /// model of the fleet once, whereas a miss is usually a typo.</para>
    /// </summary>
    internal static string ResolutionMissDisclosure(Snapshot snapshot, string? requestedName)
    {
        if (snapshot.IsEmpty)
        {
            return "";
        }

        var text = new StringBuilder();
        var named = !string.IsNullOrWhiteSpace(requestedName);
        var subject = named ? $"'{requestedName!.Trim()}'" : "That server";

        var matching = named ? snapshot.PeersCovering(requestedName) : Array.Empty<Peer>();
        if (matching.Count > 0)
        {
            /* Two peers can legitimately both claim a name (overlapping `matches`, e.g. "use1" and
               "prod-sql"), so the follow-on sentence agrees in number rather than saying "That is a SEPARATE
               store" about a list of two. */
            var single = matching.Count == 1;
            text.Append(subject)
                .Append(" is not monitored HERE, and it matches the declared coverage of ")
                .Append(single ? "peer store " : "these peer stores: ")
                .Append(string.Join("; ", matching.Select(Describe)))
                .Append(single
                    ? ". That is a SEPARATE Darling store with its own MCP endpoint; this server cannot read it, " +
                      "so point the client at that endpoint (or tell your operator which store answers for this " +
                      "server) rather than concluding the server is unmonitored."
                    : ". Those are SEPARATE Darling stores, each with its own MCP endpoint; this server cannot read " +
                      "them, so point the client at whichever one owns this server (or ask your operator) rather " +
                      "than concluding the server is unmonitored.");
        }
        else
        {
            text.Append(subject)
                .Append(" is not monitored HERE.");

            if (snapshot.Peers.Count > 0)
            {
                text.Append(" It matches no declared peer store's coverage either, so it may genuinely be " +
                            "unmonitored, but the peer declarations are prose plus optional name patterns, not a " +
                            "live registry, so check the coverage list before concluding that. Declared peer stores " +
                            "(separate Darling stores with their own MCP endpoints; this server cannot read them): ")
                    .Append(string.Join("; ", snapshot.Peers.Select(Describe)))
                    .Append('.');
            }
        }

        if (snapshot.ThisStoreCovers.Length > 0)
        {
            text.Append(" This store covers: ").Append(snapshot.ThisStoreCovers).Append('.');
        }

        return text.ToString();
    }

    /// <summary>
    /// The disclosure appended when the registry itself is EMPTY (#2339). <c>list_servers</c> answers that case with prose rather than
    /// the JSON envelope, so the peer block would otherwise vanish where "no servers here" with no mention of the siblings gives the
    /// wrong conclusion. "" when nothing is declared.
    /// </summary>
    internal static string EmptyRegistryDisclosure(Snapshot snapshot)
    {
        if (snapshot.IsEmpty)
        {
            return "";
        }

        var text = new StringBuilder();

        if (snapshot.Peers.Count > 0)
        {
            text.Append(" This store is one of SEVERAL monitoring this fleet, so an empty registry here says " +
                        "nothing about what the others hold. Declared peer stores (separate Darling stores with " +
                        "their own MCP endpoints; this server cannot read them): ")
                .Append(string.Join("; ", snapshot.Peers.Select(Describe)))
                .Append('.');
        }

        if (snapshot.ThisStoreCovers.Length > 0)
        {
            text.Append(" This store covers: ").Append(snapshot.ThisStoreCovers).Append('.');
        }

        return text.ToString();
    }

    /// <summary>
    /// The <c>peer_fleets</c> note <c>list_servers</c> carries when nothing is declared. An empty list means either this is the only
    /// store or the operator never declared the siblings, and this server cannot tell which, so it says so instead of letting an empty
    /// array read as the whole fleet.
    /// </summary>
    internal const string NoPeersDeclaredNote =
        "No peer stores are declared (darling.json's \"peers\" block is absent or empty). That means EITHER this is " +
        "the only Darling store monitoring this fleet, OR the operator has not declared its siblings: this server " +
        "cannot tell those apart, so a server missing from the list above is not proof that nobody monitors it.";

    /// <summary>The <c>peer_fleets</c> note when peers ARE declared: what they are, and what they are not.</summary>
    internal const string PeersDeclaredNote =
        "Peer fleets are SEPARATE Darling stores, each with its own MCP endpoint and its own server registry. They " +
        "are DECLARED here for disclosure only: this server cannot read a peer's data, forward a query to it, or " +
        "confirm it is up. A server inside a peer's coverage must be asked of that peer's endpoint. 'matches' lists " +
        "the server-name substrings that peer declares it monitors, and is empty when the peer declared none.";
}
