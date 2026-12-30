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
using System.Text;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// #3430: a per-METRIC ceiling on REPEAT deliveries, so one fault across N servers costs a bounded number of channel posts.
/// <see cref="AlertFingerprint"/> hashes the server name, so one fault on N servers is N fingerprints. Composed with
/// <see cref="IncidentCooldown"/> on each channel path (<see cref="EmailSendCore"/>, <see cref="WebhookAlertService"/>).
/// <para>A delivery folds (nothing posts, the pair goes on the metric's roster) only when the caller asked for aggregation (Summary
/// mode), every fingerprint was delivered on this channel before, and a repeat for the metric already posted in the window. A first
/// notice always posts (#1154: a per-metric key silently dropped distinct incidents). The roster names every folded pair
/// (<see cref="RosterHeading"/>, extends #3313).</para>
/// <para>State is in memory, so a restart costs one extra post and one missing roster line. Every uncertainty resolves to "post": no
/// delivery mode, no history, or a carrier that delivered nothing releases its reservation.</para>
/// </summary>
public sealed class RepeatDeliveryBudget
{
    /// <summary>
    /// Heading of the roster item the carrier post carries. A detail item, so all four webhook channels, both email bodies
    /// and the in-app dialog render it from <see cref="AlertContext.Details"/> without special handling.
    /// </summary>
    public const string RosterHeading = "Other Servers Affected";

    /// <summary>
    /// Fact naming how many (server, fingerprint) pairs the roster covers. A bare count, so a consumer reads the number
    /// without parsing <see cref="RosterListFactName"/>. A fact name is a consumer API (see
    /// <see cref="AlertIncidentRenderer"/>), so it is declared here.
    /// </summary>
    public const string RosterCountFactName = "Affected";

    /// <summary>Fact carrying the enumeration itself, one entry per folded (server, fingerprint).</summary>
    public const string RosterListFactName = "Also Affected";

    /// <summary>
    /// Fact stating how many entries the enumeration omitted. Emitted only when <see cref="MaxEnumeratedEntries"/> was
    /// reached, so its absence means the list is complete.
    /// </summary>
    public const string RosterOmittedFactName = "Not Listed";

    /// <summary>
    /// How many entries the roster spells out. Above this the list is truncated and <see cref="RosterOmittedFactName"/>
    /// states the remainder. Set well above any fleet size the product runs at, so reaching it means something other than
    /// a fleet-wide fault.
    /// </summary>
    public const int MaxEnumeratedEntries = 120;

    /// <summary>
    /// How many folded entries one metric's roster retains. A memory bound, not a policy: dropping the quietest costs a
    /// roster line, not a first notice (see <c>Prune</c> for what an expired entry can still cost). Entries also expire
    /// two windows after they last folded.
    /// </summary>
    public const int MaxTrackedEntriesPerMetric = 600;

    /// <summary>
    /// How many characters of a fingerprint a roster line shows. Dedup keys from <see cref="AlertFingerprint"/> are 64-char
    /// SHA-256 hex, and a prefix is enough to correlate a line with the incident's own card and the <c>config_alert_log</c>
    /// row. A shorter key (the #2716 callers pass a human-readable name) is shown whole.
    /// </summary>
    public const int FingerprintDisplayLength = 12;

    private readonly ConcurrentDictionary<string, MetricState> _metrics = new(StringComparer.Ordinal);

    /// <summary>
    /// Decides whether this delivery posts and what roster it carries. The roster is not cleared: the caller calls <see cref="Commit"/>
    /// after a successful send or <see cref="Release"/> after one that delivered nothing, so failed entries stay for the next carrier.
    /// </summary>
    /// <param name="metricName">The immutable metric name, not a custom rule's display name, so a rule aggregates across servers.</param>
    /// <param name="serverLabel">The server as an operator reads it, for the roster line.</param>
    /// <param name="cooldown">The <see cref="IncidentCooldown.EvaluateAsync"/> decision, already
    /// <see cref="IncidentCooldown.Decision.ShouldSend"/>. Read for its "now", <see cref="IncidentCooldown.Decision.AnyFirstNotice"/> and
    /// <see cref="IncidentCooldown.Decision.DeliverableDedupKeys"/>.</param>
    /// <param name="window">The same <c>delivery.cooldown_minutes</c> window the cooldown was evaluated on.</param>
    /// <param name="serverKey">The server's persistence id. Roster entries key on it because two registrations on one Azure SQL logical
    /// server share a fingerprint and label. Null or blank keeps the label key.</param>
    /// <param name="aggregateRepeats">False for <see cref="AlertNotificationMode.PerEvent"/> and callers with no mode: per-event consumers
    /// count recurrences on the #1140 fingerprint (#1141), so none may be hidden. False also declines the roster.</param>
    /// <param name="incidents">The alert's incidents, read only for <see cref="AlertIncident.OccurrenceCount"/>. Nothing is
    /// retained.</param>
    public Decision Evaluate(
        string metricName,
        string serverLabel,
        IncidentCooldown.Decision cooldown,
        TimeSpan window,
        bool aggregateRepeats,
        IReadOnlyList<AlertIncident>? incidents = null,
        string? serverKey = null)
    {
        if (cooldown is null)
        {
            throw new ArgumentNullException(nameof(cooldown));
        }

        if (!aggregateRepeats)
        {
            return Decision.Unaggregated;
        }

        var metric = metricName ?? string.Empty;
        var state = _metrics.GetOrAdd(metric, _ => new MetricState());

        /* No I/O inside the lock, and the lock is per metric rather than global: the engine evaluates
           DIFFERENT servers concurrently, so "am I this window's carrier" is a read-modify-write two servers
           reach at the same instant. Without it both would read an unstamped carrier time, both would post,
           and both would render the same roster. */
        lock (state)
        {
            state.Prune(cooldown.EvaluatedAtUtc, window);

            var repeat = !cooldown.AnyFirstNotice;

            /* #4732: a carrier time AHEAD of this evaluation (the wall clock stepped back since it was reserved) is
               replaced by this evaluation's time, so the window holds one window from the first evaluation that
               sees the step, not the step plus the window. (This assembly does not reference
               PerformanceMonitor.Common, where LastFiredStamp holds the rule for stamps kept in maps.) */
            if (state.LastCarrierUtc is DateTime ahead && ahead > cooldown.EvaluatedAtUtc)
            {
                state.LastCarrierUtc = cooldown.EvaluatedAtUtc;
            }

            /* #5641: a tier escalation (Warning to Critical) is new information, not a repeat of the card the window
               already carried, so it is never folded; it still takes the carrier slot below, which restarts the
               window. */
            if (repeat &&
                !cooldown.Bypassed &&
                state.LastCarrierUtc is DateTime last &&
                cooldown.EvaluatedAtUtc - last < window)
            {
                var tickets = state.Fold(serverLabel, serverKey, cooldown.DeliverableDedupKeys, incidents, cooldown.EvaluatedAtUtc);
                return Decision.Folded(metric, state.Count, tickets);
            }

            /* Reserve BEFORE the send so a concurrent sibling folds rather than posting a second card, and
               stamp it with the evaluation instant so a Release that never runs expires on its own at the end
               of the window instead of muting the metric's repeats forever. Neither caller releases from a
               finally — each decides on its send outcome and both sit inside an outer catch that swallows —
               so an exception escaping the send path skips Release, and the expiry is what bounds that.
               Two barriers, because the one that matters is the one that fails. */
            if (repeat)
            {
                state.LastCarrierUtc = cooldown.EvaluatedAtUtc;
            }

            var carried = state.SnapshotKeys();
            var roster = state.BuildRoster(carried, out var listed);
            return Decision.Carrier(metric, cooldown.EvaluatedAtUtc, repeat, carried, roster, listed);
        }
    }

    /// <summary>
    /// Clears the roster entries a successful carrier post named, and marks the tickets of the pairs it spelled out as
    /// <see cref="RosterTicket.Named"/>. A pair first folded WHILE that send was in flight stays for the next carrier.
    /// </summary>
    public void Commit(Decision decision)
    {
        if (decision is null)
        {
            throw new ArgumentNullException(nameof(decision));
        }

        if (decision.CarriedEntryKeys.Count == 0 || !_metrics.TryGetValue(decision.MetricName, out var state))
        {
            return;
        }

        lock (state)
        {
            state.Remove(decision.CarriedEntryKeys);
            foreach (var ticket in decision.CarriedTickets)
            {
                ticket.MarkNamed();
            }
        }
    }

    /// <summary>
    /// Gives back a carrier reservation whose send delivered nothing, so the next repeat can post. Clears only the
    /// reservation this decision made, since a newer one has superseded it. The roster is left alone: a send that
    /// delivered nothing named nothing.
    /// </summary>
    public void Release(Decision decision)
    {
        if (decision is null)
        {
            throw new ArgumentNullException(nameof(decision));
        }

        if (!decision.ReservedWindow || !_metrics.TryGetValue(decision.MetricName, out var state))
        {
            return;
        }

        lock (state)
        {
            if (state.LastCarrierUtc == decision.EvaluatedAtUtc)
            {
                state.LastCarrierUtc = null;
            }
        }
    }

    /// <summary>
    /// What <see cref="Evaluate"/> decided, as one value so a caller cannot take the send decision and drop
    /// the roster that belongs with it.
    /// </summary>
    public sealed class Decision
    {
        /// <summary>The answer for a caller that did not ask for aggregation: post, carry nothing, and hold
        /// no reservation to commit or release.</summary>
        internal static readonly Decision Unaggregated =
            new(true, null, 0, string.Empty, default, false, Array.Empty<string>(), Array.Empty<RosterTicket>(), Array.Empty<RosterTicket>());

        private Decision(
            bool shouldSend,
            AlertDetailItem? roster,
            int rosterEntryCount,
            string metricName,
            DateTime evaluatedAtUtc,
            bool reservedWindow,
            IReadOnlyList<string> carriedEntryKeys,
            IReadOnlyList<RosterTicket> carriedTickets,
            IReadOnlyList<RosterTicket> foldedTickets)
        {
            ShouldSend = shouldSend;
            Roster = roster;
            RosterEntryCount = rosterEntryCount;
            MetricName = metricName;
            EvaluatedAtUtc = evaluatedAtUtc;
            ReservedWindow = reservedWindow;
            CarriedEntryKeys = carriedEntryKeys;
            CarriedTickets = carriedTickets;
            FoldedTickets = foldedTickets;
        }

        /// <summary>Whether this delivery posts. False means folded: recorded on the metric's roster and
        /// named by the next carrier, never dropped.</summary>
        public bool ShouldSend { get; }

        /// <summary>
        /// The roster item to render alongside the alert, or null when nothing is owed. Appended to the delivery-scoped
        /// copy of the context by <see cref="IncidentDeliveryFilter.ForDelivery"/>, never to the caller's instance, so the
        /// history row and every surface reading it stay unchanged (the #3313 split).
        /// </summary>
        public AlertDetailItem? Roster { get; }

        /// <summary>How many folded (server, fingerprint) pairs this decision accounts for — what
        /// <see cref="Roster"/> covers on a carrier, and the metric's live roster size on a fold — so a
        /// caller can log the aggregate without re-reading the item's fields.</summary>
        public int RosterEntryCount { get; }

        /// <summary>The metric this decision is about — the aggregation axis, carried so
        /// <see cref="Commit"/> and <see cref="Release"/> need no second argument that could disagree.</summary>
        internal string MetricName { get; }

        /// <summary>The instant <see cref="Evaluate"/> ran, which is the cooldown's own evaluation instant.
        /// Identifies this decision's reservation so <see cref="Release"/> cannot drop a newer one.</summary>
        internal DateTime EvaluatedAtUtc { get; }

        /// <summary>Whether this decision consumed the metric's window. False on a first notice, which posts
        /// outside the budget entirely.</summary>
        internal bool ReservedWindow { get; }

        /// <summary>The roster entry keys this post names, cleared by <see cref="Commit"/>.</summary>
        internal IReadOnlyList<string> CarriedEntryKeys { get; }

        /// <summary>The tickets of the pairs this post spells out. Entries past <see cref="MaxEnumeratedEntries"/> are only
        /// counted in the message, so theirs are not here.</summary>
        internal IReadOnlyList<RosterTicket> CarriedTickets { get; }

        /// <summary>On a fold, one ticket per pair it recorded, which tells later whether a message named the pair. Else empty.</summary>
        public IReadOnlyList<RosterTicket> FoldedTickets { get; }

        internal static Decision Folded(string metricName, int rosterEntryCount, IReadOnlyList<RosterTicket> foldedTickets) =>
            new(false, null, rosterEntryCount, metricName, default, false, Array.Empty<string>(), Array.Empty<RosterTicket>(), foldedTickets);

        internal static Decision Carrier(
            string metricName,
            DateTime evaluatedAtUtc,
            bool reservedWindow,
            IReadOnlyList<string> carriedEntryKeys,
            AlertDetailItem? roster,
            IReadOnlyList<RosterTicket> carriedTickets) =>
            new(true, roster, carriedEntryKeys.Count, metricName, evaluatedAtUtc, reservedWindow, carriedEntryKeys, carriedTickets, Array.Empty<RosterTicket>());
    }

    /* One metric's aggregate state: when a repeat last posted, and every (server, fingerprint) folded since
       the last carrier named them. Guarded by locking the instance itself (see Evaluate). */
    private sealed class MetricState
    {
        private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);

        public DateTime? LastCarrierUtc { get; set; }

        public int Count => _entries.Count;

        /// <summary>Records a folded delivery's fingerprints and returns their tickets.</summary>
        public IReadOnlyList<RosterTicket> Fold(
            string serverLabel,
            string? serverKey,
            IReadOnlyList<string>? dedupKeys,
            IReadOnlyList<AlertIncident>? incidents,
            DateTime nowUtc)
        {
            /* A metric-level alert (CPU, memory, tempdb, low disk, a job with no parseable incident) has no
               fingerprint at all, so its roster line is the server alone. That is the same fan-out — one CPU
               threshold breached on 15 servers is 15 metric-level keys — so it folds on the same axis rather
               than being exempted for lacking a fingerprint it never had. */
            if (dedupKeys is not { Count: > 0 })
            {
                return new[] { Record(serverLabel, serverKey, string.Empty, occurrences: 0, nowUtc) };
            }

            var tickets = new List<RosterTicket>(dedupKeys.Count);
            foreach (var dedupKey in dedupKeys)
            {
                tickets.Add(Record(serverLabel, serverKey, dedupKey, OccurrencesFor(incidents, dedupKey), nowUtc));
            }

            return tickets;
        }

        public IReadOnlyList<string> SnapshotKeys()
        {
            if (_entries.Count == 0)
            {
                return Array.Empty<string>();
            }

            var keys = new List<string>(_entries.Count);
            foreach (var key in _entries.Keys)
            {
                keys.Add(key);
            }

            return keys;
        }

        /// <param name="keys">The entries the roster covers.</param>
        /// <param name="listed">The tickets of the entries the roster spells out.</param>
        public AlertDetailItem? BuildRoster(IReadOnlyList<string> keys, out IReadOnlyList<RosterTicket> listed)
        {
            if (keys.Count == 0)
            {
                listed = Array.Empty<RosterTicket>();
                return null;
            }

            var tickets = new List<RosterTicket>();
            listed = tickets;
            var list = new StringBuilder();
            var enumerated = 0;
            foreach (var key in keys)
            {
                if (enumerated == MaxEnumeratedEntries)
                {
                    break;
                }

                if (!_entries.TryGetValue(key, out var entry))
                {
                    continue;
                }

                if (enumerated > 0)
                {
                    list.Append("; ");
                }

                list.Append(entry.Describe());
                tickets.Add(entry.Ticket);
                entry.OnCarrier = true;
                enumerated++;
            }

            var item = new AlertDetailItem { Heading = RosterHeading };
            item.Fields.Add((RosterCountFactName, keys.Count.ToString(CultureInfo.InvariantCulture)));
            item.Fields.Add((RosterListFactName, list.ToString()));
            if (keys.Count > enumerated)
            {
                item.Fields.Add((RosterOmittedFactName,
                    (keys.Count - enumerated).ToString(CultureInfo.InvariantCulture)));
            }

            return item;
        }

        public void Remove(IReadOnlyList<string> keys)
        {
            foreach (var key in keys)
            {
                _entries.Remove(key);
            }
        }

        /// <summary>
        /// Drops entries untouched for over 2x the window, as <c>IncidentCooldown.Evict</c> does. An edge alert that fires once within two
        /// windows of the key's last send and finds no later carrier can lose its announcement (#10161).
        /// </summary>
        public void Prune(DateTime nowUtc, TimeSpan window)
        {
            var pruneBefore = nowUtc - TimeSpan.FromTicks(window.Ticks * 2);
            List<string>? stale = null;
            foreach (var pair in _entries)
            {
                if (pair.Value.LastUtc < pruneBefore)
                {
                    (stale ??= new List<string>()).Add(pair.Key);
                }
            }

            if (stale is not null)
            {
                Remove(stale);
            }
        }

        private RosterTicket Record(string serverLabel, string? serverKey, string dedupKey, int occurrences, DateTime nowUtc)
        {
            /* The id when there is one, else the label: the label is not an identity (see Evaluate's serverKey). */
            var key = (string.IsNullOrEmpty(serverKey) ? serverLabel : serverKey) + " " + dedupKey;
            if (_entries.TryGetValue(key, out var existing))
            {
                existing.Folds++;
                existing.LastUtc = nowUtc;
                if (occurrences > existing.Occurrences)
                {
                    existing.Occurrences = occurrences;
                }

                /* A message already in flight was written before this fold, so its commit must not answer for it. */
                if (existing.OnCarrier)
                {
                    existing.Ticket = new RosterTicket();
                    existing.OnCarrier = false;
                }

                return existing.Ticket;
            }

            /* At the cap, drop the entry quiet longest rather than refusing the new one: the roster is most
               useful describing what is happening now, and the quietest entry is the one most likely to have
               stopped. */
            if (_entries.Count >= MaxTrackedEntriesPerMetric)
            {
                EvictQuietest();
            }

            var added = new Entry
            {
                ServerLabel = serverLabel,
                DedupKey = dedupKey,
                Occurrences = occurrences,
                Folds = 1,
                LastUtc = nowUtc
            };
            _entries[key] = added;
            return added.Ticket;
        }

        private void EvictQuietest()
        {
            string? quietestKey = null;
            var quietest = DateTime.MaxValue;
            foreach (var pair in _entries)
            {
                if (pair.Value.LastUtc < quietest)
                {
                    quietest = pair.Value.LastUtc;
                    quietestKey = pair.Key;
                }
            }

            if (quietestKey is not null)
            {
                _entries.Remove(quietestKey);
            }
        }

        private static int OccurrencesFor(IReadOnlyList<AlertIncident>? incidents, string dedupKey)
        {
            if (incidents is null)
            {
                return 0;
            }

            foreach (var incident in incidents)
            {
                if (string.Equals(incident.DedupKey, dedupKey, StringComparison.Ordinal))
                {
                    return incident.OccurrenceCount;
                }
            }

            return 0;
        }
    }

    /* One folded (server, fingerprint): what it takes to write a roster line, and nothing that would keep an
       alert's attachment XML alive for the life of the roster. */
    private sealed class Entry
    {
        public string ServerLabel { get; set; } = string.Empty;

        public string DedupKey { get; set; } = string.Empty;

        public int Occurrences { get; set; }

        public int Folds { get; set; }

        public DateTime LastUtc { get; set; }

        /// <summary>What the folds since the last carrier's roster was written hold.</summary>
        public RosterTicket Ticket { get; set; } = new();

        /// <summary>Whether a carrier's roster was written with <see cref="Ticket"/> on it.</summary>
        public bool OnCarrier { get; set; }

        /// <summary>
        /// One roster line: <c>SRV-A (1a2b3c4d5e6f, 4 occurrences)</c> ("1 occurrence" for one). The fingerprint is
        /// truncated (see <see cref="FingerprintDisplayLength"/>), and the occurrence gauge shows only when the incident
        /// carried one, so a zero never reads as "measured none".
        /// </summary>
        public string Describe()
        {
            var parts = new List<string>(2);

            if (DedupKey.Length > 0)
            {
                parts.Add(DedupKey.Length > FingerprintDisplayLength
                    ? DedupKey.Substring(0, FingerprintDisplayLength)
                    : DedupKey);
            }

            if (Occurrences > 0)
            {
                parts.Add(string.Format(CultureInfo.InvariantCulture, "{0} {1}", Occurrences, Occurrences == 1 ? "occurrence" : "occurrences"));
            }

            return parts.Count > 0
                ? ServerLabel + " (" + string.Join(", ", parts) + ")"
                : ServerLabel;
        }
    }
}

/// <summary>
/// What a folded delivery keeps to learn later whether a message that went out named its (server, fingerprint) pair. An entry that expires,
/// or is dropped at the memory cap, leaves its ticket unnamed.
/// </summary>
public sealed class RosterTicket
{
    /* Written under the metric's lock and read without it, from another thread. */
    private volatile bool _named;

    /// <summary>Whether a message that went out named the pair.</summary>
    public bool Named => _named;

    internal void MarkNamed() => _named = true;
}
