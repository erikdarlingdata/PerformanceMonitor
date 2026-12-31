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

    /// <summary>Heading of the item that names the folded incidents of the card's own server, which no other card showed (#14309).</summary>
    public const string OwnRosterHeading = "Also On This Server";

    /// <summary>Fact naming how many folded incidents <see cref="OwnRosterHeading"/> covers.</summary>
    public const string OwnRosterCountFactName = "Held Back";

    /// <summary>Fact carrying the enumeration of <see cref="OwnRosterHeading"/>.</summary>
    public const string OwnRosterListFactName = "Not Posted Separately";

    /// <summary>
    /// Fact stating how many entries the enumeration omitted. Emitted only when <see cref="MaxEnumeratedEntries"/> was
    /// reached, so its absence means the list is complete.
    /// </summary>
    public const string RosterOmittedFactName = "Not Listed";

    /// <summary>
    /// How many entries each of the roster's lists spells out. Above this the list is truncated and <see cref="RosterOmittedFactName"/>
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

            state.BuildRoster(serverLabel, serverKey, cooldown.DeliverableDedupKeys, out var others, out var own, out var carried);
            return Decision.Carrier(metric, cooldown.EvaluatedAtUtc, repeat, carried, others, own);
        }
    }

    /// <summary>
    /// Settles the roster of a carrier post that went out: names the folds it spelled out (<see cref="RosterTicket.Named"/>) and clears its
    /// entries. A pair that folded again WHILE that send was in flight stays for the next carrier, and so does a list no message showed.
    /// The folds of the card's own incidents are named by the card itself.
    /// </summary>
    /// <param name="decision">The carrier's decision.</param>
    /// <param name="listShown">How many characters of <see cref="Decision.RosterList"/> the delivered messages showed. An entry past them is
    /// cleared, and not named. At 0 the list was left out, and its entries stay owed.</param>
    /// <param name="ownListShown">The same for <see cref="Decision.OwnRosterList"/>: a channel cuts each list on its own.</param>
    public void Commit(Decision decision, int listShown = int.MaxValue, int ownListShown = int.MaxValue)
    {
        if (decision is null)
        {
            throw new ArgumentNullException(nameof(decision));
        }

        if (decision.Carried.Count == 0 || !_metrics.TryGetValue(decision.MetricName, out var state))
        {
            return;
        }

        lock (state)
        {
            foreach (var carried in decision.Carried)
            {
                var shown = carried.Place switch
                {
                    RosterPlace.Card => int.MaxValue,
                    RosterPlace.OwnList => ownListShown,
                    _ => listShown
                };
                if (shown == 0)
                {
                    continue;
                }

                if (carried.ListEnd <= shown)
                {
                    carried.Ticket.NameThrough(carried.Folds);
                }

                state.RemoveUnchanged(carried);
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
            new(true, null, null, 0, string.Empty, default, false, Array.Empty<CarriedEntry>(), Array.Empty<RosterTicket>());

        private Decision(
            bool shouldSend,
            AlertDetailItem? roster,
            AlertDetailItem? ownRoster,
            int rosterEntryCount,
            string metricName,
            DateTime evaluatedAtUtc,
            bool reservedWindow,
            IReadOnlyList<CarriedEntry> carried,
            IReadOnlyList<RosterTicket> foldedTickets)
        {
            ShouldSend = shouldSend;
            Roster = roster;
            OwnRoster = ownRoster;
            RosterEntryCount = rosterEntryCount;
            MetricName = metricName;
            EvaluatedAtUtc = evaluatedAtUtc;
            ReservedWindow = reservedWindow;
            Carried = carried;
            FoldedTickets = foldedTickets;
        }

        /// <summary>Whether this delivery posts. False means folded: recorded on the metric's roster and
        /// named by the next carrier, never dropped.</summary>
        public bool ShouldSend { get; }

        /// <summary>
        /// The roster item naming the other servers, or null when none is owed. Appended to the delivery-scoped
        /// copy of the context by <see cref="IncidentDeliveryFilter.ForDelivery"/>, never to the caller's instance, so the
        /// history row and every surface reading it stay unchanged (the #3313 split).
        /// </summary>
        public AlertDetailItem? Roster { get; }

        /// <summary>The item naming the card's own server's folded incidents, or null. Rendered as <see cref="Roster"/> is.</summary>
        public AlertDetailItem? OwnRoster { get; }

        /// <summary>The value of the roster's <see cref="RosterListFactName"/> fact, or empty.</summary>
        internal string RosterList => ListOf(Roster, RosterListFactName);

        /// <summary>The value of the own roster's <see cref="OwnRosterListFactName"/> fact, or empty.</summary>
        internal string OwnRosterList => ListOf(OwnRoster, OwnRosterListFactName);

        private static string ListOf(AlertDetailItem? item, string factName) =>
            item?.Fields.Find(f => f.Label == factName).Value ?? string.Empty;

        /// <summary>How many folded (server, fingerprint) pairs this decision accounts for — what
        /// <see cref="Roster"/> and <see cref="OwnRoster"/> cover on a carrier, and the metric's live roster size on a fold — so a
        /// caller can log the aggregate without re-reading the item's fields. The card's own incidents are not counted.</summary>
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

        /// <summary>The entries this post's roster covers, as they were when it was written. Settled by <see cref="Commit"/>.</summary>
        internal IReadOnlyList<CarriedEntry> Carried { get; }

        /// <summary>On a fold, one ticket per pair it recorded, which tells later whether a message named the pair. Else empty.</summary>
        public IReadOnlyList<RosterTicket> FoldedTickets { get; }

        internal static Decision Folded(string metricName, int rosterEntryCount, IReadOnlyList<RosterTicket> foldedTickets) =>
            new(false, null, null, rosterEntryCount, metricName, default, false, Array.Empty<CarriedEntry>(), foldedTickets);

        internal static Decision Carrier(
            string metricName,
            DateTime evaluatedAtUtc,
            bool reservedWindow,
            IReadOnlyList<CarriedEntry> carried,
            AlertDetailItem? roster,
            AlertDetailItem? ownRoster) =>
            new(true, roster, ownRoster, carried.Count(static c => c.Place != RosterPlace.Card), metricName, evaluatedAtUtc, reservedWindow, carried, Array.Empty<RosterTicket>());
    }

    /// <summary>One roster entry as a carrier's message holds it.</summary>
    /// <param name="Key">The entry's key in the metric's state.</param>
    /// <param name="Ticket">The entry's ticket, which tells it from a later entry with the same key.</param>
    /// <param name="Folds">The entry's fold count when the roster was written.</param>
    /// <param name="Place">Where the message names the entry.</param>
    /// <param name="ListEnd">Where the entry ends in its section's list. Null past <see cref="MaxEnumeratedEntries"/>, where it is only
    /// counted.</param>
    internal readonly record struct CarriedEntry(string Key, EntryTicket Ticket, int Folds, RosterPlace Place, int? ListEnd);

    /// <summary>Where a carrier's message names a folded entry.</summary>
    internal enum RosterPlace
    {
        /// <summary><see cref="Decision.RosterList"/>, the other servers.</summary>
        OthersList,

        /// <summary><see cref="Decision.OwnRosterList"/>, the card's own server.</summary>
        OwnList,

        /// <summary>The card itself, which is about this incident, so neither list repeats it.</summary>
        Card,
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

        /// <summary>The roster of a card about one server: that server's own folds in <paramref name="own"/>, every other server's in
        /// <paramref name="others"/>. Either is null when it has no entry. The card's own incidents are in neither.</summary>
        /// <param name="cardDedupKeys">The incidents the card shows, null or empty for a metric-level alert.</param>
        /// <param name="carried">Every entry, with where its section's list spells it out.</param>
        public void BuildRoster(
            string cardLabel,
            string? cardKey,
            IReadOnlyList<string>? cardDedupKeys,
            out AlertDetailItem? others,
            out AlertDetailItem? own,
            out IReadOnlyList<CarriedEntry> carried)
        {
            var covered = new List<CarriedEntry>(_entries.Count);
            carried = covered;
            var onCard = (cardDedupKeys is { Count: > 0 } ? cardDedupKeys : new[] { string.Empty })
                .Select(dedupKey => EntryKey(cardLabel, cardKey, dedupKey))
                .ToHashSet(StringComparer.Ordinal);
            foreach (var key in onCard)
            {
                if (_entries.TryGetValue(key, out var entry))
                {
                    covered.Add(new CarriedEntry(key, entry.Ticket, entry.Folds, RosterPlace.Card, 0));
                }
            }

            others = BuildSection(ownServer: false, RosterHeading, RosterCountFactName, RosterListFactName);
            own = BuildSection(ownServer: true, OwnRosterHeading, OwnRosterCountFactName, OwnRosterListFactName);

            AlertDetailItem? BuildSection(bool ownServer, string heading, string countFactName, string listFactName)
            {
                var count = 0;
                var list = new StringBuilder();
                foreach (var pair in _entries)
                {
                    var entry = pair.Value;
                    if (onCard.Contains(pair.Key) || entry.IsOn(cardLabel, cardKey) != ownServer)
                    {
                        continue;
                    }

                    var listed = count < MaxEnumeratedEntries;
                    if (listed)
                    {
                        if (count > 0)
                        {
                            list.Append("; ");
                        }

                        list.Append(entry.Describe());
                    }

                    count++;
                    covered.Add(new CarriedEntry(pair.Key, entry.Ticket, entry.Folds, ownServer ? RosterPlace.OwnList : RosterPlace.OthersList, listed ? list.Length : null));
                }

                if (count == 0)
                {
                    return null;
                }

                var item = new AlertDetailItem { Heading = heading };
                item.Fields.Add((countFactName, count.ToString(CultureInfo.InvariantCulture)));
                item.Fields.Add((listFactName, list.ToString()));
                if (count > MaxEnumeratedEntries)
                {
                    item.Fields.Add((RosterOmittedFactName, (count - MaxEnumeratedEntries).ToString(CultureInfo.InvariantCulture)));
                }

                return item;
            }
        }

        /// <summary>Removes an entry a delivered message covered, unless it folded again since that message was written.</summary>
        public void RemoveUnchanged(CarriedEntry carried)
        {
            if (_entries.TryGetValue(carried.Key, out var entry)
                && ReferenceEquals(entry.Ticket, carried.Ticket)
                && entry.Folds == carried.Folds)
            {
                _entries.Remove(carried.Key);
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
                foreach (var key in stale)
                {
                    _entries.Remove(key);
                }
            }
        }

        /* The id when there is one, else the label: the label is not an identity (see Evaluate's serverKey). */
        private static string EntryKey(string serverLabel, string? serverKey, string dedupKey) =>
            (string.IsNullOrEmpty(serverKey) ? serverLabel : serverKey) + " " + dedupKey;

        private RosterTicket Record(string serverLabel, string? serverKey, string dedupKey, int occurrences, DateTime nowUtc)
        {
            var key = EntryKey(serverLabel, serverKey, dedupKey);
            if (_entries.TryGetValue(key, out var existing))
            {
                existing.Folds++;
                existing.LastUtc = nowUtc;
                if (occurrences > existing.Occurrences)
                {
                    existing.Occurrences = occurrences;
                }

                return new RosterTicket(existing.Ticket, existing.Folds);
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
                ServerKey = serverKey,
                DedupKey = dedupKey,
                Occurrences = occurrences,
                Folds = 1,
                LastUtc = nowUtc
            };
            _entries[key] = added;
            return new RosterTicket(added.Ticket, added.Folds);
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

        public string? ServerKey { get; set; }

        public string DedupKey { get; set; } = string.Empty;

        public int Occurrences { get; set; }

        public int Folds { get; set; }

        public DateTime LastUtc { get; set; }

        /// <summary>The entry's one ticket, for as long as the entry lives.</summary>
        public EntryTicket Ticket { get; } = new();

        /// <summary>Whether the entry is on the server a card is about. The server ids decide when both keys are one, since two servers can
        /// share a label. A self-alert's key names the alert, not a server, so there the label decides.</summary>
        public bool IsOn(string cardLabel, string? cardKey) =>
            TriageLink.ParseServerId(ServerKey) is { } id && TriageLink.ParseServerId(cardKey) is { } cardId
                ? id == cardId
                : string.Equals(ServerLabel, cardLabel, StringComparison.Ordinal);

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
/// What a folded delivery keeps to learn later whether a message that went out named its (server, fingerprint) pair: the entry's ticket and
/// the number of its own fold. An entry that expires, or is dropped at the memory cap, leaves its folds unnamed.
/// </summary>
public sealed class RosterTicket
{
    private readonly EntryTicket _entry;
    private readonly int _fold;

    internal RosterTicket(EntryTicket entry, int fold)
    {
        _entry = entry;
        _fold = fold;
    }

    /// <summary>Whether a message that went out named the pair with this fold in it.</summary>
    public bool Named => _entry.NamedThrough >= _fold;
}

/// <summary>How far the folds of one roster entry have been named in messages that went out.</summary>
internal sealed class EntryTicket
{
    /* Written under the metric's lock and read without it, from another thread. */
    private volatile int _namedThrough;

    /// <summary>The newest fold a delivered message named. 0 while none did.</summary>
    public int NamedThrough => _namedThrough;

    /// <summary>Call under the metric's lock. An older message that is answered late never lowers the number.</summary>
    public void NameThrough(int fold) => _namedThrough = Math.Max(_namedThrough, fold);
}
