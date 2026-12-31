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

namespace PerformanceMonitor.Common;

/// <summary>
/// #8146: the counts a ring-buffer collector leaves on its run when the buffer evicted events before the read or
/// the session dropped them, and the reader that turns them back into a sentence. The labels live here so the
/// writer and every reader move together (see <see cref="RingBufferTruncationNote"/>).
/// </summary>
public static class RingBufferLossNote
{
    public const string EvictedLabel = "ring_buffer_evicted";
    public const string DroppedLabel = "xe_session_dropped";
    public const string UnknownLabel = "ring_buffer_loss_unknown";
    public const string AtLeastLabel = "ring_buffer_loss_at_least";
    public const string MemoryCappedLabel = "ring_buffer_memory_capped";
    public const string WindowSecondsLabel = "ring_buffer_loss_window_s";
    public const string LimitLabel = "ring_buffer_events_limit";
    public const string LimitBelowSettingLabel = "ring_buffer_limit_below_setting";

    public const string SettingHint = "the ring-buffer event limit setting (xeRingBufferMaxEvents in darling.json, xe_ring_buffer_max_events in Lite's settings.json; it applies when the session is next created)";

    /// <summary>What an unknown run can have met: its session has another create time, or lower totals, than the last good read saw (#13034).</summary>
    internal const string SessionChangeCauses = "(restarted, created again, on another replica, or the server's clock changed)";

    public readonly record struct Loss(long Evicted, long Dropped, bool Unknown, bool AtLeast, bool MemoryCapped, bool Truncated, long WindowSeconds, long Limit, bool LimitBelowSetting);

    /// <summary>True when the note carries evicted, dropped or unknown above zero. Reads label=value pairs anywhere in the note.</summary>
    public static bool TryParse(string? note, out Loss loss)
    {
        loss = default;
        if (string.IsNullOrWhiteSpace(note))
        {
            return false;
        }

        long evicted = 0, dropped = 0, unknown = 0, atLeast = 0, memory = 0, window = 0, limit = 0, below = 0;
        foreach (var token in note.Split(new[] { ' ', ';' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var eq = token.IndexOf('=', StringComparison.Ordinal);
            if (eq <= 0
                || !long.TryParse(token.AsSpan(eq + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            {
                continue;
            }

            var label = token.AsSpan(0, eq);
            if (label.SequenceEqual(EvictedLabel))
            {
                evicted = value;
            }
            else if (label.SequenceEqual(DroppedLabel))
            {
                dropped = value;
            }
            else if (label.SequenceEqual(UnknownLabel))
            {
                unknown = value;
            }
            else if (label.SequenceEqual(AtLeastLabel))
            {
                atLeast = value;
            }
            else if (label.SequenceEqual(MemoryCappedLabel))
            {
                memory = value;
            }
            else if (label.SequenceEqual(WindowSecondsLabel))
            {
                window = value;
            }
            else if (label.SequenceEqual(LimitLabel))
            {
                limit = value;
            }
            else if (label.SequenceEqual(LimitBelowSettingLabel))
            {
                below = value;
            }
        }

        if (evicted == 0 && dropped == 0 && unknown == 0)
        {
            return false;
        }

        loss = new Loss(
            evicted, dropped, unknown > 0, atLeast > 0, memory > 0,
            RingBufferTruncationNote.TryParse(note, out _, out _), window, limit, below > 0);
        return true;
    }

    /// <summary>The plain sentence for a run that lost events, or null when the note says nothing was lost.</summary>
    public static string? Describe(string? note)
    {
        if (!TryParse(note, out var loss))
        {
            return null;
        }

        var inv = CultureInfo.InvariantCulture;
        var happened = new List<string>();
        if (loss.Evicted > 0)
        {
            happened.Add(string.Format(inv, "evicted {0}{1:N0} events before they were read", loss.AtLeast ? "at least " : "", loss.Evicted));
        }

        if (loss.Dropped > 0)
        {
            happened.Add(string.Format(inv, "dropped {0:N0} events before they reached its targets (its buffers were full)", loss.Dropped));
        }

        if (loss.Unknown)
        {
            happened.Add("seems to have changed " + SessionChangeCauses + ", so events evicted from its buffer or dropped in that span cannot be counted");
        }

        var text = string.Format(
            inv,
            "In the {0} before this run the session {1}.",
            RingBufferTruncationNote.FormatAge(loss.WindowSeconds),
            string.Join(", and ", happened));

        if (loss.Dropped > 0)
        {
            text += " The dropped count is session-wide and a larger event limit does not help it; collect more often.";
        }

        if (loss.Evicted > 0)
        {
            if (loss.MemoryCapped)
            {
                text += " The buffer was full at its 4 MB memory cap, so a larger event limit would not help. Collect more often.";
            }
            else if (loss.Truncated)
            {
                text += " This read was already truncated at about 4 MB of XML, so a larger event limit would not help. Collect more often.";
            }
            else
            {
                var holds = loss.Limit > 0 ? string.Format(inv, " The session holds at most {0:N0} events.", loss.Limit) : "";
                text += holds + " Raise " + SettingHint + ", or collect more often.";
            }
        }

        if (loss.LimitBelowSetting)
        {
            text += string.Format(
                inv,
                " This session's limit is {0:N0}, below the configured setting: it was created before the setting changed or by another install.",
                loss.Limit);

            /* #8146: the steps that apply it. Only the install's own long-query session is recreated for this; the shared
               sessions are the operator's call, because other installs read them too. */
            text += " The install's own long-query session is recreated with the setting once, after its next read (once per start and per setting value; a failed attempt is tried again an hour later; on Azure SQL Database only in the databases its sessions are created in). If it still shows a lower limit after that, the engine did not take the option."
                + " To apply it to the shared deadlock or blocked-process session, drop that session (Darling: --drop-xe-sessions;"
                + " Lite: the drop SQL in " + DocsSite.LiteExtendedEvents + ") and the next ensure recreates it with the setting;"
                + " another install watching the same server may recreate it first with its own value.";
        }

        return text;
    }

    /// <summary>The loss notes of a window of runs, summed.</summary>
    public readonly record struct LossWindow(long Evicted, long Dropped, int UnknownRuns, DateTime FirstLossUtc, DateTime LastLossUtc, string NewestNote)
    {
        /// <summary>
        /// The runs that read a ring buffer SQL Server cut off and carry no loss of their own (#14176). The cut hides the newest events,
        /// and a later run may still read them, so they may be missing but are not known to be lost.
        /// </summary>
        public int TruncatedRuns { get; init; }

        /// <summary>A read of the window's runs failed (#14235), so events may have been lost that nothing here counts.</summary>
        public bool NotRead { get; init; }

        /// <summary>The window holds a failed read and no loss that another read found.</summary>
        internal bool IsOnlyNotRead => NotRead && Evicted == 0 && Dropped == 0 && UnknownRuns == 0 && TruncatedRuns == 0;

        /// <summary>The window whose read failed: it knows of no loss and rules none out.</summary>
        public static LossWindow Unread(DateTime startUtc, DateTime endUtc) => new(0, 0, 0, startUtc, endUtc, "") { NotRead = true };

        /// <summary>The runs whose note <see cref="TryParse"/> calls lossy or <see cref="RingBufferTruncationNote"/> calls truncated, summed, or null when none is. The newest note is the newest run's, a tie on time going to the greater note.</summary>
        public static LossWindow? FromRuns(IEnumerable<(DateTime CollectionTime, string? Note)> runs)
        {
            ArgumentNullException.ThrowIfNull(runs);
            long evicted = 0, dropped = 0;
            var unknownRuns = 0;
            var truncatedRuns = 0;
            var count = 0;
            var first = DateTime.MaxValue;
            var last = DateTime.MinValue;
            string? newest = null;
            foreach (var (time, note) in runs)
            {
                if (!TryParse(note, out var loss))
                {
                    if (!RingBufferTruncationNote.TryParse(note, out _, out _))
                    {
                        continue;
                    }

                    truncatedRuns++;
                }

                count++;
                evicted += loss.Evicted;
                dropped += loss.Dropped;
                if (loss.Unknown)
                {
                    unknownRuns++;
                }

                if (time < first)
                {
                    first = time;
                }

                if (time > last || (time == last && string.CompareOrdinal(note, newest) > 0))
                {
                    last = time;
                    newest = note;
                }
            }

            return count == 0 ? null : new LossWindow(evicted, dropped, unknownRuns, first, last, newest!) { TruncatedRuns = truncatedRuns };
        }

        /// <summary>
        /// The payload of <c>ring_buffer_loss</c>. A window whose runs all found a different session or a cut-off buffer has nothing countable, so
        /// both counts are null there, never 0 (REVIEW-TRAPS:20/36). A failed read adds <c>read_failed</c>, and with no other loss every
        /// count and time is null. <paramref name="databaseFiltered"/> adds the note
        /// that a database filter does not narrow the loss.
        /// </summary>
        public IReadOnlyDictionary<string, object?> ToPayload(bool databaseFiltered = false)
        {
            /* Zero in both sums means no run of the window could be counted: each is an unknown or a truncated one. */
            var countable = Evicted > 0 || Dropped > 0;
            var payload = new Dictionary<string, object?>
            {
                ["evicted_events"] = countable ? Evicted : null,
                ["dropped_events"] = countable ? Dropped : null,
                ["unknown_spans"] = IsOnlyNotRead ? null : UnknownRuns,
                ["truncated_runs"] = IsOnlyNotRead ? null : TruncatedRuns,
                ["first_loss_utc"] = IsOnlyNotRead ? null : Iso(FirstLossUtc),
                ["last_loss_utc"] = IsOnlyNotRead ? null : Iso(LastLossUtc),
                ["note"] = Sentence(),
            };
            if (NotRead)
            {
                payload["read_failed"] = true;
            }

            if (databaseFiltered)
            {
                payload["database_filter_note"] = RingBufferLossAnswer.DatabaseFilterNote;
            }

            return payload;
        }

        /* The same "o" round-trip text the neighbouring timestamp keys use, with the Z of an instant the store holds in UTC. */
        private static string Iso(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

        /// <summary>
        /// The <c>note</c> of the payload: the window's totals, then the newest run's own sentence
        /// (<see cref="Describe"/>, or <see cref="RingBufferTruncationNote.Describe"/> for a run that is only truncated).
        /// </summary>
        private string Sentence()
        {
            if (IsOnlyNotRead)
            {
                return "The read that checks for lost events failed, so events may be missing.";
            }

            var inv = CultureInfo.InvariantCulture;
            var parts = new List<string>();
            if (Evicted > 0)
            {
                parts.Add(CountText.Plural(Evicted, "event") + (Evicted == 1 ? " was" : " were") + " evicted from the ring buffer before collection");
            }

            if (Dropped > 0)
            {
                parts.Add(CountText.Plural(Dropped, "event") + (Dropped == 1 ? " was dropped by the session before it reached its targets" : " were dropped by the session before they reached its targets"));
            }

            if (UnknownRuns > 0)
            {
                parts.Add(CountText.Plural(UnknownRuns, "span") + (UnknownRuns == 1 ? " before a run" : ", each before a run") + " that found what looks like a different capture session"
                    + (UnknownRuns == 1 ? "" : ",") + " could not be counted");
            }

            if (TruncatedRuns > 0)
            {
                parts.Add(CountText.Plural(TruncatedRuns, "run") + " read a ring buffer that SQL Server cut off, so its newest events were hidden and some may be missing");
            }

            /* The times are the collector runs that FOUND the loss; each loss happened in the window before its run. */
            var first = FirstLossUtc.ToString("yyyy-MM-dd HH:mm", inv);
            var last = LastLossUtc.ToString("yyyy-MM-dd HH:mm", inv);
            /* #8572: its own sentence, so the last count does not read as the thing that was found ("1 span ... could not be counted found by the run"). */
            var found = first == last
                ? string.Format(inv, ". This was found by the run at {0} UTC", first)
                : string.Format(inv, ". This was found by the runs between {0} and {1} UTC", first, last);
            var text = string.Join("; ", parts) + found;
            var latest = Describe(NewestNote) ?? (RingBufferTruncationNote.Describe(NewestNote) is { } truncated ? truncated + "." : null);
            text = latest is null ? text : text + ". Latest: " + latest;
            return NotRead ? text.TrimEnd('.') + ". The same check of another capture session failed, so more events may be missing." : text;
        }
    }
}
