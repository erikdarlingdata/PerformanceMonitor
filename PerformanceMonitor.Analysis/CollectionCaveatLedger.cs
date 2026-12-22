/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One pass's collection outcome, dated (#3691). An empty <see cref="Failures"/> is a clean pass, the only evidence a
/// family recovered.
/// </summary>
/// <param name="AnalysisTimeUtc">When the pass that produced this snapshot ran.</param>
/// <param name="Failures">The failed family reads, one entry per failed read. Empty on a clean pass.</param>
/// <param name="FamiliesTotal">How many families the pass's collector runs, the denominator.</param>
public sealed record CollectionCaveatSnapshot(
    DateTime AnalysisTimeUtc,
    IReadOnlyList<CollectionFailure> Failures,
    int FamiliesTotal);

/// <summary>
/// What recent analysis passes could not read, per server for the whole process (#3691). Static because a scheduled
/// sweep builds a fresh analysis service per pass. <see cref="Shared"/> is an instance so tests use their own.
/// <para>Bounded to <see cref="MaxPassesPerServer"/> and not persisted: the store may be what failed. Payloads carry
/// <see cref="StartedUtc"/> because a restart forgets.</para>
/// <para>Clean passes are recorded too, or a failure looks current forever (#3010).</para>
/// <para>Each ring is mutated and copied under its own lock.</para>
/// </summary>
public sealed class CollectionCaveatLedger
{
    /// <summary>
    /// The process's ledger, written by every analysis pass and read by the <c>get_collection_health</c> tools on both SKUs.
    /// See the class remarks for why it is a static instance.
    /// </summary>
    public static CollectionCaveatLedger Shared { get; } = new CollectionCaveatLedger();

    /// <summary>
    /// How many passes per server the ring holds. The scheduled sweep runs about hourly, so 24 is about a day: long enough that
    /// a nightly maintenance window's timeouts are still visible in the morning, short enough that a week-old episode is not read
    /// as current. Nothing fires on it.
    /// </summary>
    public const int MaxPassesPerServer = 24;

    /// <summary>
    /// When this ledger began remembering. Every payload carries it because these in-memory counts reset on restart. An empty
    /// ledger means "no pass since this stamp", never "no pass failed".
    /// </summary>
    public DateTime StartedUtc { get; } = DateTime.UtcNow;

    /// <summary>
    /// One server's ring: a fixed array plus a write cursor, so recording allocates nothing and the oldest pass is overwritten.
    /// <c>_count</c> saturates at the array length so a reader can state a true denominator ("2 of 2", not "2 of 24").
    /// </summary>
    private sealed class Ring
    {
        private readonly CollectionCaveatSnapshot?[] _passes = new CollectionCaveatSnapshot?[MaxPassesPerServer];
        private int _next;
        private int _count;

        /// <summary>The display name the newest recorded pass ran under. Held so a reader that has only a
        /// server id can name the server without a store read; the MCP tools resolve their own name and do
        /// not use this, and it exists so the ledger is readable on its own terms.</summary>
        public string ServerName { get; set; } = string.Empty;

        public void Add(CollectionCaveatSnapshot pass)
        {
            _passes[_next] = pass;
            _next = (_next + 1) % _passes.Length;
            if (_count < _passes.Length) _count++;
        }

        /// <summary>The remembered passes, NEWEST FIRST — the order every reader wants, so the reversal
        /// happens once here rather than at each call site.</summary>
        public List<CollectionCaveatSnapshot> Newest()
        {
            var result = new List<CollectionCaveatSnapshot>(_count);
            for (var i = 0; i < _count; i++)
            {
                var index = ((_next - 1 - i) % _passes.Length + _passes.Length) % _passes.Length;
                if (_passes[index] is CollectionCaveatSnapshot pass) result.Add(pass);
            }
            return result;
        }
    }

    private readonly ConcurrentDictionary<int, Ring> _byServer = new ConcurrentDictionary<int, Ring>();

    /// <summary>
    /// Records every pass, clean ones included, since only those show recovery. The failures are copied: the list is the
    /// live context's and could grow after recording.
    /// </summary>
    /// <param name="serverId">The server the pass ran for.</param>
    /// <param name="serverName">Its display name, so a reader has something to name without a store read.</param>
    /// <param name="analysisTimeUtc">When the pass ran.</param>
    /// <param name="failures">The failed family reads. Empty on a clean pass.</param>
    /// <param name="familiesTotal">How many families the collector runs.</param>
    public void Record(
        int serverId,
        string serverName,
        DateTime analysisTimeUtc,
        IReadOnlyList<CollectionFailure> failures,
        int familiesTotal)
    {
        var pass = new CollectionCaveatSnapshot(
            analysisTimeUtc,
            failures is null ? [] : failures.ToArray(),
            familiesTotal);

        var ring = _byServer.GetOrAdd(serverId, static _ => new Ring());
        lock (ring)
        {
            ring.ServerName = serverName ?? string.Empty;
            ring.Add(pass);
        }
    }

    /// <summary>
    /// The newest pass remembered for a server, or false when this process has run none for it (a fresh
    /// service, a server whose sweep has not reached its analysis leg yet, or a restart since the last one).
    /// </summary>
    public bool TryGetLatest(int serverId, out CollectionCaveatSnapshot? snapshot)
    {
        snapshot = Newest(serverId).FirstOrDefault();
        return snapshot is not null;
    }

    /// <summary>The display name the server's newest recorded pass ran under, or null when this process has
    /// recorded no pass for it — the ledger's own id-to-name answer, so a reader holding an id is not forced
    /// into a store read to say which server a caveat belongs to.</summary>
    public string? ServerNameOf(int serverId)
    {
        if (!_byServer.TryGetValue(serverId, out var ring)) return null;
        lock (ring)
        {
            return ring.ServerName;
        }
    }

    /// <summary>
    /// How many of the last <paramref name="lastN"/> passes for this server carried a failure for
    /// <paramref name="family"/>, so the tool can say "failed on 6 of the last 6 passes". A family whose two reads both failed
    /// in one pass counts once: the unit is the pass.
    /// </summary>
    public int RecentPassCount(int serverId, string family, int lastN)
    {
        if (string.IsNullOrEmpty(family) || lastN <= 0) return 0;
        return Newest(serverId)
            .Take(lastN)
            .Count(p => p.Failures.Any(f => string.Equals(f.Family, family, StringComparison.Ordinal)));
    }

    /// <summary>How many passes this ledger holds for a server, capped at <see cref="MaxPassesPerServer"/> —
    /// the denominator <see cref="RecentPassCount"/>'s figure is stated against.</summary>
    public int PassesRemembered(int serverId) => Newest(serverId).Count;

    /// <summary>The remembered passes for a server, newest first; empty for a server this process has run no
    /// pass for. Copied out under the ring's lock, computed outside it.</summary>
    private List<CollectionCaveatSnapshot> Newest(int serverId)
    {
        if (!_byServer.TryGetValue(serverId, out var ring)) return [];
        lock (ring)
        {
            return ring.Newest();
        }
    }

    /// <summary>
    /// The one-sentence contract that travels with every block this class builds: the layer it describes, what a family named
    /// in it means for the findings, and that it is process memory with a start stamp rather than a store read.
    /// </summary>
    public string Note() =>
        "The analysis pass's own reads of the collectors' tables: a DIFFERENT layer from the collector rows above, which say whether the data was written. A family here means verdicts about it are absent from analyze_server for that pass, whatever the collector's own row says. Process memory since "
        + StartedUtc.ToString("o", CultureInfo.InvariantCulture)
        + "; a service restart forgets, so an absent block is never evidence that every pass was clean.";

    /// <summary>
    /// The <c>analysis_caveats</c> block, or null when no remembered pass failed.
    /// <para>A clean latest pass can still owe one: the counts describe the latest pass, while <c>entries</c> come from the
    /// newest failed one, flagged <c>recovered</c>. "n of m" counts the passes the ledger holds.</para>
    /// </summary>
    public object? ToPayload(int serverId)
    {
        var passes = Newest(serverId);
        if (passes.Count == 0) return null;

        var latest = passes[0];
        var entriesFrom = passes.FirstOrDefault(p => p.Failures.Count > 0);
        if (entriesFrom is null) return null;

        var remembered = passes.Count;
        return new
        {
            analysis_time = latest.AnalysisTimeUtc.ToString("o", CultureInfo.InvariantCulture),
            families_failed = latest.Failures.Select(f => f.Family).Distinct(StringComparer.Ordinal).Count(),
            families_total = latest.FamiliesTotal,
            passes_remembered = remembered,
            /* True when the latest pass read every family and an older remembered pass did not: the entries
               below are history, and the family they name is being read again. The flag rather than a
               subtraction of the two stamps, because a caller keying on "is this current" must not have to
               compare timestamps to find out. */
            recovered = latest.Failures.Count == 0,
            entries_from = entriesFrom.AnalysisTimeUtc.ToString("o", CultureInfo.InvariantCulture),
            entries = entriesFrom.Failures.Select(f => new
            {
                family = f.Family,
                read = f.Read,
                outcome = CollectionFailure.Label(f.Outcome),
                message = f.Message,
                failed_in_last_passes = string.Format(
                    CultureInfo.InvariantCulture,
                    "{0} of {1}",
                    RecentPassCount(serverId, f.Family, MaxPassesPerServer),
                    remembered)
            }).ToList(),
            /* The pass-level sentence, built by the same CollectionCaveats.Describe the Warning log line and
               every analyze_server payload use — so an operator reading this block and an operator grepping
               the service log are reading one sentence rather than two paraphrases that could drift. */
            finding = CollectionCaveats.Describe(entriesFrom.Failures, entriesFrom.FamiliesTotal),
            note = Note()
        };
    }

    /// <summary>
    /// Adds <c>analysis_caveats</c> to a payload object only when a block is owed. With nothing owed the same
    /// <paramref name="payload"/> reference is returned, so a payload on a clean ledger cannot move a byte (the
    /// <see cref="CollectionCaveats.Attach"/> contract). <c>McpHelpers.JsonOptions</c> writes nulls, so a literal
    /// <c>analysis_caveats = …</c> property would put a null key on every clean server's <c>get_collection_health</c>.
    /// </summary>
    public object Attach(object payload, int serverId, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var block = ToPayload(serverId);
        if (block is null) return payload;

        var node = JsonSerializer.SerializeToNode(payload, options)?.AsObject()
            ?? throw new InvalidOperationException("the payload did not serialize to a JSON object");
        node["analysis_caveats"] = JsonSerializer.SerializeToNode(block, options);
        return node;
    }
}
