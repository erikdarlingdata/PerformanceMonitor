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
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Normalizes a stored <c>contentious_object</c> label to the <c>blocked_process_report</c> form before it becomes an
/// incident identity (#1876). <c>dmv_blocking_snapshots</c> writes <c>[schema].[object]</c> or, for KEY/PAGE/RID locks,
/// the raw wait resource, which would alert one table twice. A raw wait resource carries a per-value lock hash, so it
/// collapses to the <c>Unresolved:</c> sentinel.
/// <para>Total and idempotent: the <c>top_blocking_chains</c> drill-down <c>UNION</c>s both sources and cannot tell them
/// apart.</para>
/// </summary>
public static class ContentiousObjectLabel
{
    /// <summary>The report collector's sentinel prefix, spelled once for both the producer's format and this.</summary>
    public const string UnresolvedPrefix = "Unresolved: ";

    /// <summary>What the report collector's <c>ISNULL(DB_NAME(...), N'unknown')</c> writes for a database it cannot name.</summary>
    public const string UnknownDatabase = "unknown";

    /// <summary>
    /// A wait resource's leading type token: ALL CAPS, then <c>": "</c>. Matches <c>KEY: </c>, <c>PAGE: </c>,
    /// <c>ALLOCATION_UNIT: </c>. Does not match <c>Unresolved: </c> (mixed case) or a plain <c>schema.object</c> (no colon).
    /// </summary>
    private static readonly Regex s_waitResource =
        new(@"^[A-Z][A-Z0-9_]*: ", RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /// <summary>
    /// The lock-type order the collector's own classifier uses — an embedded type in a compound resource
    /// wins over the leading token, and the four are tested in this exact sequence.
    /// </summary>
    private static readonly string[] s_lockTypes = { "KEY", "OBJECT", "RID", "PAGE" };

    /// <summary>
    /// Returns <paramref name="value"/> in report-collector form. <paramref name="databaseName"/> names the
    /// database in a sentinel this has to synthesize; it is unused for a value that needs no rewrite.
    /// </summary>
    public static string Normalize(string? value, string? databaseName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return value ?? string.Empty;
        }

        var trimmed = value.Trim();

        if (trimmed[0] == '[')
        {
            /* A QUOTENAME'd path is the DMV side's RESOLVED form and the report side's is unquoted, so
               the only difference between them is the brackets. Unquoting rather than string-replacing
               keeps an identifier that legitimately contains ']' (doubled by QUOTENAME) intact; anything
               that does not parse cleanly is left alone rather than mangled. */
            return TryUnquotePath(trimmed, out var plain) ? plain : value;
        }

        if (!s_waitResource.IsMatch(trimmed))
        {
            return value;
        }

        var lockType = LockTypeOf(trimmed);
        var database = string.IsNullOrWhiteSpace(databaseName) ? UnknownDatabase : databaseName.Trim();

        return lockType.Length == 0
            ? UnresolvedPrefix + "database: " + database
            : UnresolvedPrefix + lockType.ToLowerInvariant() + " lock, database: " + database;
    }

    /// <summary>
    /// The collector's classifier, in C#: a type embedded anywhere in a compound resource wins, otherwise
    /// the leading token up to the first colon, upper-cased and capped at the same 32 characters.
    /// </summary>
    private static string LockTypeOf(string waitResource)
    {
        foreach (var candidate in s_lockTypes)
        {
            if (waitResource.Contains(candidate + ": ", StringComparison.Ordinal))
            {
                return candidate;
            }
        }

        var colon = waitResource.IndexOf(':', StringComparison.Ordinal);
        var token = colon >= 0 ? waitResource[..colon] : waitResource;
        token = token.ToUpperInvariant();
        return token.Length <= 32 ? token : token[..32];
    }

    /// <summary>Reverses <c>QUOTENAME(a) + '.' + QUOTENAME(b)</c>, including its doubled <c>]]</c> escape.</summary>
    private static bool TryUnquotePath(string value, out string plain)
    {
        plain = string.Empty;
        var parts = new List<string>(2);
        var i = 0;

        while (i < value.Length)
        {
            if (value[i] != '[')
            {
                return false;
            }

            i++;
            var part = new System.Text.StringBuilder();
            var closed = false;
            while (i < value.Length)
            {
                if (value[i] == ']')
                {
                    if (i + 1 < value.Length && value[i + 1] == ']')
                    {
                        part.Append(']');
                        i += 2;
                        continue;
                    }

                    i++;
                    closed = true;
                    break;
                }

                part.Append(value[i]);
                i++;
            }

            if (!closed)
            {
                return false;
            }

            parts.Add(part.ToString());

            if (i == value.Length)
            {
                break;
            }

            if (value[i] != '.')
            {
                return false;
            }

            i++;
            if (i == value.Length)
            {
                return false;
            }
        }

        if (parts.Count == 0)
        {
            return false;
        }

        plain = string.Join('.', parts);
        return true;
    }
}

/// <summary>
/// Groups raw blocked-process rows into distinct incidents with occurrence count, wait range and dedup fingerprint
/// (#1140, #1141). Both apps' "Blocking Detected" builders call it.
/// <para>Identity is the resolved contentious object (stable across index rebuilds), else database plus the
/// literal-stripped blocked/blocking query pair.</para>
/// </summary>
public static class BlockingIncidentGrouper
{
    /// <summary>One blocked-process sample projected from each app's row model into a shared shape.</summary>
    /// <param name="Attachment">
    /// #3330: this sample's own blocked-process report, so the incident it groups into attaches its own rather than the first in the
    /// window. Null on a DMV-snapshot row, which has no report.
    /// </param>
    /// <param name="Blocker">#13880: the blocking session at this sample. Null from a producer whose rows do not carry it. Not part of the identity.</param>
    /// <param name="Wait">#14445: what tells this row's wait from another. Null from a producer whose rows do not carry it, and each such row
    /// counts as one wait.</param>
    public readonly record struct BlockedEvent(
        string? Database,
        string? ContentiousObject,
        string? BlockedQuery,
        string? BlockingQuery,
        long WaitTimeMs,
        string? LockMode = null,
        AlertIncidentAttachment? Attachment = null,
        BlockerFacts? Blocker = null,
        WaitKey? Wait = null);

    /// <summary>The blocked session, its blocker and the time of the report. <paramref name="Partition"/> is the source and the session
    /// scope: rows that differ in it are never one wait.</summary>
    public sealed record WaitKey(string Partition, int BlockedSpid, int BlockingSpid, DateTime? EventTime);

    /// <summary>The number of waits in these rows: a session that waits for several blockers has a row for each and is one wait.</summary>
    public static int CountWaits(IReadOnlyCollection<BlockedEvent> rows)
    {
        var keyed = rows.Where(r => r.Wait is not null).ToList();
        return rows.Count - keyed.Count + BlockingWaits.Collapse(
            keyed, r => r.Wait!.Partition, r => r.Wait!.BlockedSpid, r => r.Wait!.BlockingSpid, r => r.Wait!.EventTime, r => r.WaitTimeMs).Count;
    }

    /// <summary>The blocking session as one sample saw it. Both times are UTC. <c>BlockingQuery</c> is that sample's own text, which can
    /// differ from the event's.</summary>
    public sealed record BlockerFacts(
        DateTime? EventTime, int BlockedSpid, int BlockingSpid, string? Status, int? OpenTransactionCount, DateTime? LastBatchEndUtc,
        string? BlockingQuery);

    /// <summary>The card field that says the head blocker was asleep with an open transaction (#13880).</summary>
    public const string BlockerStateLabel = "Blocker State";

    /// <summary>The card field that counts the blockers of one wait, when it has several. The card shows one of them.</summary>
    public const string BlockersLabel = "Blockers";

    /// <summary>True for a session that was asleep and held at least one open transaction.</summary>
    public static bool IsIdleInTransaction(string? status, int? openTransactionCount) =>
        openTransactionCount > 0 && string.Equals(status?.Trim(), "sleeping", StringComparison.OrdinalIgnoreCase);

    /// <summary>One distinct blocking incident: a representative chain, its true occurrence count and
    /// wait range, and the dedup <see cref="AlertIncident"/>.</summary>
    public sealed record BlockingGroup(
        string? Database,
        string? ContentiousObject,
        string? BlockedQuery,
        string? BlockingQuery,
        int OccurrenceCount,
        long MinWaitMs,
        long MaxWaitMs,
        AlertIncident Incident,
        string? BlockerState = null,
        string? WaitType = null,
        int? BlockerCount = null);

    private static readonly Regex s_stringLiteral = new("'(?:[^']|'')*'", RegexOptions.Compiled);
    private static readonly Regex s_numericLiteral = new(@"\b\d+(\.\d+)?\b", RegexOptions.Compiled);
    private static readonly Regex s_whitespace = new(@"\s+", RegexOptions.Compiled);

    /// <summary>
    /// One group per distinct incident, highest occurrence count first, ties in order of first appearance.
    /// </summary>
    /// <param name="cutStatement">Cuts the card's statements (#5320). Callers with raw statement text pass a judge-then-cut
    /// (this project cannot reference the statement filter), null keeps the plain cut. Identity never reads it.</param>
    public static List<BlockingGroup> Group(
        string serverName, IEnumerable<BlockedEvent> events, Func<string, string>? cutStatement = null)
    {
        var order = new List<string>();
        var buckets = new Dictionary<string, List<BlockedEvent>>(StringComparer.Ordinal);

        foreach (var raw in events ?? Enumerable.Empty<BlockedEvent>())
        {
            /* #1876: normalize the label HERE, at the one point every blocking fingerprint passes
               through, rather than where the two collectors' rows are merged. Both matter:
               - Coverage. Two independent producers group blocking (the live alert builders and the
                 analysis drill-down, whose SQL UNIONs the two collectors), and only one of them goes
                 through the merge. Normalizing at the identity is the only placement a third producer
                 cannot arrive without.
               - Not destroying evidence. dmv_blocking_snapshots stores NO wait_resource column, so for
                 a lock it could not resolve, contentious_object IS the raw resource — the hobt id and
                 lock hash included. Rewriting it at the merge would erase that from every grid and MCP
                 payload the merge also feeds. Storage and display keep what the collector wrote; only
                 the INCIDENT IDENTITY is normalized. */
            var e = raw with
            {
                ContentiousObject = ContentiousObjectLabel.Normalize(raw.ContentiousObject, raw.Database),
            };

            var identity = IdentityKey(e);
            if (!buckets.TryGetValue(identity, out var list))
            {
                list = new List<BlockedEvent>();
                buckets[identity] = list;
                order.Add(identity);
            }
            list.Add(e);
        }

        var groups = new List<BlockingGroup>(order.Count);
        foreach (var identity in order)
        {
            var rows = buckets[identity];
            /* The identity reads the first row, so the objects it lists keep their spelling whichever row the card shows. */
            var first = rows[0];
            var heads = HeadSamples(rows);
            var representative = heads
                .Where(r => !string.IsNullOrWhiteSpace(r.BlockingQuery))
                .DefaultIfEmpty(first)
                .First();
            var minWait = rows.Min(r => r.WaitTimeMs);
            var maxWait = rows.Max(r => r.WaitTimeMs);
            var waitRange = FormatWaitRange(minWait, maxWait);
            var waitCount = CountWaits(rows);

            var hasObject = !string.IsNullOrWhiteSpace(first.ContentiousObject);
            var incident = hasObject
                ? AlertFingerprint.ForObjects(
                    serverName, AlertFingerprint.Blocking,
                    new[] { first.ContentiousObject! }, waitCount, waitRange)
                : AlertFingerprint.ForKey(
                    serverName, AlertFingerprint.Blocking,
                    FingerprintKey(identity, first),
                    DatabaseDisplay(first.Database), waitCount, waitRange);

            // ForObjects/ForKey only return null on empty identity, which IdentityKey already excludes,
            // so incident is non-null here; guard defensively rather than assert.
            if (incident is null)
                continue;

            // #1141: carry the chain's forensic detail on the incident so per-event cards keep it
            // (Summary already shows it via the builder's items; this travels for the per-event split).
            /* #2361: the group already knows its database, so the incident carries it rather than leaving a
               consumer to string-search Details[] for it. Attached at the `with` so both the ForObjects and
               ForKey branches above get it from one place. UnknownDatabase is ContentiousObjectLabel's sentinel for
               "the row had none" and becomes null here -- a literal "unknown" in a Database field reads as a
               database actually called that. */
            /* #3330: the report of the sample on the card. A DMV-snapshot sample has none, so the group's first report
               stands in, and never one of another incident. */
            var blockerState = BlockerState(heads.FirstOrDefault(), representative);
            int? blockerCount = waitCount == 1 && rows.Count > 1 ? rows.Count : null;
            var enriched = incident with
            {
                DetailFields = BlockingDetail(representative, blockerState, blockerCount, cutStatement ?? Truncate),
                Database = IncidentDatabaseHelpers.NormalizeDatabase(representative.Database),
                Attachment = rows.Prepend(representative).Select(r => r.Attachment).FirstOrDefault(a => a is { IsComplete: true }),
                MuteEvents = rows.Select(r => new AlertMuteEvent(r.Database, new[] { r.BlockedQuery, r.BlockingQuery })).ToList(),
            };

            groups.Add(new BlockingGroup(
                representative.Database, representative.ContentiousObject,
                representative.BlockedQuery, representative.BlockingQuery,
                waitCount, minWait, maxWait, enriched, blockerState, WaitTypeText(representative.LockMode), blockerCount));
        }

        groups.Sort((a, b) => b.OccurrenceCount.CompareTo(a.OccurrenceCount));
        return groups;
    }

    private static string IdentityKey(BlockedEvent e) =>
        !string.IsNullOrWhiteSpace(e.ContentiousObject)
            ? "obj|" + Norm(e.Database) + "|" + Norm(e.ContentiousObject)
            : HasWithheldQuery(e)
                /* #4348: a withheld statement has no text to group on, and every one reads as the same marker, so a
                   text key would fold different statements into one incident. Key on everything that is NOT
                   withheld: the database, the visible side's literal-stripped text (the marker stands in for the
                   withheld side, so which side is withheld still matters) and the lock mode.
                   Nothing in the sample's position goes in the key: an ordinal would change when sample order
                   shifts between cycles, and the same incident would get a new dedup key and alert again.
                   The limit: two withheld chains that differ in nothing visible (same database, same visible
                   partner statement, same lock mode) are ONE incident, because BlockedEvent carries no
                   non-text identity to tell them apart. */
                ? "withheld|" + Norm(e.Database)
                    + "|" + (IsWithheld(e.BlockedQuery) ? "<withheld>" : NormalizeQuery(e.BlockedQuery))
                    + "|" + (IsWithheld(e.BlockingQuery) ? "<withheld>" : NormalizeQuery(e.BlockingQuery))
                    + "|" + Norm(e.LockMode)
                : "qp|" + QueryPairKey(e);

    /// <summary>The text the incident fingerprint is keyed on: the query pair for a text-keyed incident, the
    /// withheld-chain key for one whose text was withheld (database, visible side, lock mode; see
    /// <see cref="IdentityKey"/>).</summary>
    private static string FingerprintKey(string identity, BlockedEvent first) =>
        identity.StartsWith("withheld|", StringComparison.Ordinal) ? identity : QueryPairKey(first);

    private static bool HasWithheldQuery(BlockedEvent e) =>
        IsWithheld(e.BlockedQuery) || IsWithheld(e.BlockingQuery);

    private static bool IsWithheld(string? query) =>
        WithheldStatementMarker.IsMarker(query);

    private static string QueryPairKey(BlockedEvent e) =>
        Norm(e.Database) + "|" + NormalizeQuery(e.BlockedQuery) + "|" + NormalizeQuery(e.BlockingQuery);

    private static string[] DatabaseDisplay(string? database) =>
        string.IsNullOrWhiteSpace(database) ? Array.Empty<string>() : new[] { database! };

    private static string Norm(string? s) =>
        string.IsNullOrWhiteSpace(s) ? string.Empty : s_whitespace.Replace(s.Trim(), " ").ToLowerInvariant();

    // Strip string + numeric literals so chains differing only by parameter values group together
    // ("WHERE id = 5" and "WHERE id = 9" -> the same key), then collapse whitespace + lower.
    private static string NormalizeQuery(string? query)
    {
        if (string.IsNullOrWhiteSpace(query))
            return string.Empty;
        var s = s_stringLiteral.Replace(query, "'?'");
        s = s_numericLiteral.Replace(s, "?");
        return s_whitespace.Replace(s.Trim(), " ").ToLowerInvariant();
    }

    private static string FormatWaitRange(long minMs, long maxMs)
    {
        string Sec(long ms) => (ms / 1000.0).ToString("F1", CultureInfo.InvariantCulture) + "s";
        return minMs == maxMs ? Sec(maxMs) : Sec(minMs) + "-" + Sec(maxMs);
    }

    /// <summary>The samples that know their blocker and whose blocker was not itself blocked, newest first. At one time, an asleep
    /// blocker comes first.</summary>
    private static IEnumerable<BlockedEvent> HeadSamples(List<BlockedEvent> rows) =>
        rows
            .Where(r => r.Blocker is { } facts && IsKnown(facts.Status, facts.OpenTransactionCount))
            .OrderByDescending(r => r.Blocker!.EventTime ?? DateTime.MinValue)
            .ThenByDescending(r => IsIdle(r.Blocker!))
            .Where(r => !IsBlockedItself(r.Blocker!, rows));

    /// <summary>
    /// The text of <see cref="BlockerStateLabel"/>, from the newest of <see cref="HeadSamples"/>, or null when that blocker was
    /// not asleep with an open transaction.
    /// </summary>
    private static string? BlockerState(BlockedEvent newest, BlockedEvent representative)
    {
        if (newest.Blocker is not { } blocker || !IsIdle(blocker))
            return null;

        var count = blocker.OpenTransactionCount!.Value;
        var text = string.Create(CultureInfo.InvariantCulture,
            $"Asleep with {count} open transaction{(count == 1 ? "" : "s")}, session {blocker.BlockingSpid}");
        if (blocker.LastBatchEndUtc is { } ended)
            text += string.Create(CultureInfo.InvariantCulture, $", last batch ended {ended:yyyy-MM-dd HH:mm} UTC");
        text += ".";

        /* The card shows the representative's statement, which can be another session's. */
        return !string.IsNullOrWhiteSpace(representative.BlockingQuery)
            && string.Equals(blocker.BlockingQuery, representative.BlockingQuery, StringComparison.Ordinal)
                ? text + QueryIsFromItsLastBatch
                : text;
    }

    /// <summary>Added to the state only when the statement on the card is the asleep session's own.</summary>
    public const string QueryIsFromItsLastBatch = " The query shown is from its last batch.";

    private static bool IsIdle(BlockerFacts facts) => IsIdleInTransaction(facts.Status, facts.OpenTransactionCount);

    /// <summary>A sleeping blocker without a transaction count is not known: it can hold a transaction or not.</summary>
    public static bool IsKnown(string? status, int? openTransactionCount) =>
        !string.IsNullOrWhiteSpace(status)
        && (openTransactionCount.HasValue || !string.Equals(status.Trim(), "sleeping", StringComparison.OrdinalIgnoreCase));

    /// <summary>The middle session of a chain: it waits (<c>suspended</c>), and another sample within a minute has it as the blocked one.
    /// The reports of one chain can be seconds apart, so its sample can be the newest.</summary>
    private static bool IsBlockedItself(BlockerFacts facts, List<BlockedEvent> rows) =>
        string.Equals(facts.Status?.Trim(), "suspended", StringComparison.OrdinalIgnoreCase)
        && facts.EventTime is { } time
        && rows.Any(r => r.Blocker is { EventTime: { } other } blocked
            && blocked.BlockedSpid == facts.BlockingSpid
            && blocked.BlockingSpid != facts.BlockingSpid
            && (other - time).Duration() < TimeSpan.FromMinutes(1));

    // Forensic detail for a blocking incident's per-event card (#1141): the representative chain's
    // database, contentious object, the blocked/blocking query pair (truncated), and lock mode or wait type.
    private static List<AlertIncidentField> BlockingDetail(BlockedEvent e, string? blockerState, int? blockerCount, Func<string, string> cut)
    {
        var f = new List<AlertIncidentField>();
        if (!string.IsNullOrWhiteSpace(e.Database)) f.Add(new AlertIncidentField("Database", e.Database!));
        if (!string.IsNullOrWhiteSpace(e.ContentiousObject)) f.Add(new AlertIncidentField("Contentious Object", e.ContentiousObject!));
        if (!string.IsNullOrWhiteSpace(e.BlockedQuery)) f.Add(new AlertIncidentField("Blocked Query", cut(e.BlockedQuery!)));
        if (!string.IsNullOrWhiteSpace(e.BlockingQuery)) f.Add(new AlertIncidentField("Blocking Query", cut(e.BlockingQuery!)));
        if (blockerState is not null) f.Add(new AlertIncidentField(BlockerStateLabel, blockerState));
        if (blockerCount is { } blockers) f.Add(new AlertIncidentField(BlockersLabel, blockers.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        if (WaitTypeText(e.LockMode) is { } waitType) f.Add(new AlertIncidentField(WaitTypeLabel, waitType));
        else if (!string.IsNullOrWhiteSpace(e.LockMode)) f.Add(new AlertIncidentField("Lock Mode", e.LockMode!));
        return f;
    }

    /// <summary>The card field that names a wait that is no lock (#14445).</summary>
    public const string WaitTypeLabel = "Wait Type";

    /// <summary>Lock modes that hold an underscore, as <c>LCK_M_*</c> wait types spell them, with their low-priority variants.</summary>
    private static readonly Regex s_underscoredLockMode = new(
        "^(LCK_|SCH_|RIn_|RS_|RX_)|_(LOW_PRIORITY|ABORT_BLOCKERS)$", RegexOptions.Compiled | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>The wait type for the card, or null for a lock. The DMV collector stores the wait type in the lock mode column when the wait
    /// is no lock.</summary>
    private static string? WaitTypeText(string? lockMode)
    {
        var value = lockMode?.Trim();
        if (string.IsNullOrEmpty(value) || !value.Contains('_') || s_underscoredLockMode.IsMatch(value))
            return null;

        return value.ToUpperInvariant() switch
        {
            "RESOURCE_SEMAPHORE" => value + " (waits for query memory)",
            "RESOURCE_SEMAPHORE_QUERY_COMPILE" => value + " (waits for memory to compile)",
            _ => value,
        };
    }

    /* A cut that would end on the high half of a surrogate pair ends one character earlier (#11625). */
    private static string Truncate(string s) =>
        s.Length <= 300 ? s : s.Substring(0, char.IsHighSurrogate(s[299]) ? 299 : 300) + "…";
}

internal static class IncidentDatabaseHelpers
{
    /// <summary>
    /// The grouper's <c>UnknownDatabase</c> sentinel means "the row carried none" (#2361). Fine as a display string, wrong as a data
    /// member: a consumer routing on <c>Database</c> would file tickets against a database named "unknown".
    /// </summary>
    internal static string? NormalizeDatabase(string? database) =>
        string.IsNullOrWhiteSpace(database)
        || string.Equals(database, ContentiousObjectLabel.UnknownDatabase, StringComparison.OrdinalIgnoreCase)
            ? null
            : database;

    /// <summary>
    /// Pulls the #2109 <c>Database</c> fact off an incident's detail fields (#2361). Label match is case-insensitive and the first
    /// wins, because a deadlock graph spanning several databases ships them as one CSV.
    /// </summary>
    internal static string? DatabaseFromFields(IReadOnlyList<AlertIncidentField>? fields)
    {
        if (fields is null)
        {
            return null;
        }

        foreach (var field in fields)
        {
            if (string.Equals(field.Label, "Database", StringComparison.OrdinalIgnoreCase))
            {
                return NormalizeDatabase(field.Value);
            }
        }

        return null;
    }
}

/// <summary>
/// Groups deadlock events by the sorted set of fully-qualified objects involved (#1140). A deadlock spanning several
/// databases or objects is one incident, and recurrences over the same object set collapse to one fingerprint with the
/// occurrence count. Dashboard (<c>DeadlockItem.ObjectNames</c>) and Lite (<see cref="DeadlockObjectExtractor"/>) feed the
/// object lists, so the fingerprint is identical across them.
/// </summary>
public static class DeadlockIncidentGrouper
{
    /// <summary>One deadlock event projected to the distinct fully-qualified objects it involved, plus
    /// optional forensic detail (Victim SQL / Processes) carried onto the incident for per-event cards.</summary>
    /// <param name="Attachment">
    /// #3330: this event's own deadlock graph, so the incident attaches its own rather than the first in the window. An event with no
    /// parseable graph has no objects and never reaches an incident, so a deadlock incident always has one.
    /// </param>
    /// <param name="MuteEvent">#14641: what the mute rules are asked about this deadlock.</param>
    public readonly record struct DeadlockEvent(
        IReadOnlyList<string> Objects,
        IReadOnlyList<AlertIncidentField>? DetailFields = null,
        AlertIncidentAttachment? Attachment = null,
        AlertMuteEvent? MuteEvent = null);

    /// <summary>One distinct deadlock incident: the involved object set, occurrence count, and fingerprint.</summary>
    public sealed record DeadlockGroup(IReadOnlyList<string> Objects, int OccurrenceCount, AlertIncident Incident);

    /// <summary>
    /// Collapses events sharing an involved-object set into one group (highest occurrence count first). Events with no parseable
    /// objects have no fingerprintable identity and are skipped, though the builder still displays them. Empty input returns an
    /// empty list.
    /// </summary>
    public static List<DeadlockGroup> Group(string serverName, IEnumerable<DeadlockEvent> events)
    {
        var order = new List<string>();
        var counts = new Dictionary<string, int>(StringComparer.Ordinal);
        var incidents = new Dictionary<string, AlertIncident>(StringComparer.Ordinal);
        var details = new Dictionary<string, IReadOnlyList<AlertIncidentField>?>(StringComparer.Ordinal);
        var attachments = new Dictionary<string, AlertIncidentAttachment?>(StringComparer.Ordinal);
        var muteEvents = new Dictionary<string, List<AlertMuteEvent>>(StringComparer.Ordinal);

        foreach (var e in events ?? Enumerable.Empty<DeadlockEvent>())
        {
            // Probe identity first so we group by the SAME normalized set the fingerprint hashes.
            var probe = AlertFingerprint.ForObjects(serverName, AlertFingerprint.Deadlock, e.Objects ?? Array.Empty<string>());
            if (probe is null)
                continue; // no parseable objects -> not fingerprintable

            var key = probe.DedupKey;
            if (!counts.TryGetValue(key, out var current))
            {
                order.Add(key);
                incidents[key] = probe;
                muteEvents[key] = new List<AlertMuteEvent>();
                details[key] = e.DetailFields; // first event of the group is the representative
                current = 0;
            }
            counts[key] = current + 1;
            if (e.MuteEvent is not null)
            {
                muteEvents[key].Add(e.MuteEvent);
            }

            /* #3330: the group's first complete graph, whichever event the card shows. The blocking side prefers the
               report of the sample on the card, then the group's first. */
            if (attachments.GetValueOrDefault(key) is null && e.Attachment is { IsComplete: true })
            {
                attachments[key] = e.Attachment;
            }
        }

        var groups = new List<DeadlockGroup>(order.Count);
        foreach (var key in order)
        {
            var count = counts[key];
            var baseIncident = incidents[key];
            // Re-stamp the occurrence count + carry the representative's forensic detail (#1141).
            /* #2361: deadlocks carry their database as a #2109 discrete fact on the representative's detail
               fields (a CSV when the graph spans several). Reading it here is the same lookup a consumer was
               doing by hand downstream -- done once, in the projection, where it is exact. */
            var incident = baseIncident with
            {
                OccurrenceCount = count,
                DetailFields = details[key],
                Database = IncidentDatabaseHelpers.DatabaseFromFields(details[key]),
                Attachment = attachments.GetValueOrDefault(key),
                /* An event without one leaves the group to its text. */
                MuteEvents = muteEvents[key].Count == count ? muteEvents[key] : null,
            };
            groups.Add(new DeadlockGroup(incident.InvolvedObjects, count, incident));
        }

        groups.Sort((a, b) => b.OccurrenceCount.CompareTo(a.OccurrenceCount));
        return groups;
    }
}
