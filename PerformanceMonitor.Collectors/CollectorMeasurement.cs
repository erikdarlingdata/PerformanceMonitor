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
using System.Text;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One labelled COUNT a collector definition measured on the target inside the round trip it had already made (#3161),
/// the only channel a definition has into <c>collection_log.error_message</c>.
///
/// <para><see cref="Value"/> is an integer so a definition records what it measured and never what it concluded: the
/// read derives the verdict fresh on every call. A stored verdict such as "GRANT SELECT" goes stale the moment the grant
/// is issued, the failure <c>CollectorRuntimePrecondition</c> (#2546) exists to prevent. The <see cref="long"/> type
/// makes a stored verdict unrepresentable, which no keyword blocklist can guarantee.</para>
///
/// <para><see cref="Label"/> is narrow for the same reason, see <see cref="CollectorMeasurementNote.IsValidLabel"/>.</para>
///
/// <para>Repeats sum: <see cref="CollectorContext.Measure"/> accumulates a repeated label, so a per-database or per-item
/// read measures its own slice and the cycle reports the total.</para>
/// </summary>
/// <param name="Label">A snake_case count name, see <see cref="CollectorMeasurementNote.IsValidLabel"/>.</param>
/// <param name="Value">The count. Never a verdict, a name, a timestamp or a rendered sentence.</param>
public readonly record struct CollectorMeasurement(string Label, long Value);

/// <summary>
/// Renders a definition's <see cref="CollectorMeasurement"/> list into the one string <c>collection_log.error_message</c>
/// carries, and composes it with the note the host authored (#3161).
///
/// <para>A definition had no way to say why a run that succeeded with zero rows returned nothing (#3030, #3109, #3114,
/// #3153, #3154), so each was repaired at read time. Counts let the collector quote and the read frame the verdict,
/// the same division <c>CollectorRuntimePrecondition</c> (#2546) uses for runner-authored remedy text.</para>
/// </summary>
public static class CollectorMeasurementNote
{
    /// <summary>
    /// Longest accepted <see cref="CollectorMeasurement.Label"/>. Short enough that no clause fits, which
    /// is the point: the ceiling is part of the grammar rather than a storage concern.
    /// </summary>
    public const int MaxLabelLength = 40;

    /// <summary>
    /// What <see cref="Render"/> reports instead of a measurement whose label it rejected, so a dropped measurement is never
    /// silent. Throwing would fail a working collector's cycle over a typo. <see cref="CollectorContext.Measure"/> throws on
    /// the same condition, so this counter backstops a list assembled by hand.
    ///
    /// <para>Reserved at both doors: <see cref="CollectorContext.Measure"/> refuses it and <see cref="Render"/> folds it into
    /// this counter rather than printing it. Otherwise a collector measuring its own <c>invalid_labels</c> would render the
    /// label twice with two meanings.</para>
    /// </summary>
    public const string RejectedLabelCount = "invalid_labels";

    /// <summary>
    /// Whether <paramref name="label"/> is a legal count name: lowercase snake_case, starting with a letter, at most
    /// <see cref="MaxLabelLength"/> characters. The grammar has no space, punctuation or capital, so a remedy sentence
    /// cannot move from the value into the label, and an unusual label is refused rather than rendered.
    /// </summary>
    public static bool IsValidLabel(string? label)
    {
        if (string.IsNullOrEmpty(label) || label.Length > MaxLabelLength)
        {
            return false;
        }

        if (label[0] is < 'a' or > 'z')
        {
            return false;
        }

        foreach (var c in label)
        {
            if (c is (< 'a' or > 'z') and (< '0' or > '9') and not '_')
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The measurements as <c>label=value</c> pairs separated by single spaces, for example <c>candidates=1264 visible=0</c>
    /// (#3161). Null for an empty list. Invariant formatting with no grouping, so the note reads the same on any host locale
    /// and a value is one token.
    /// </summary>
    public static string? Render(IReadOnlyList<CollectorMeasurement> measurements)
    {
        if (measurements is null || measurements.Count == 0)
        {
            return null;
        }

        /* Accumulated HERE as well as in CollectorContext.Measure, and not only there. A rendered note is
           what a reader parses, and two tokens carrying the same label mean nothing whichever door they
           came through - so the guarantee belongs at the door everything must pass rather than at the one
           a hand-built list can go round. Measure's own accumulation is not redundant: it keeps
           Measurements itself a set of counts, which is what lets a definition read back what it has
           measured so far. Insertion-ordered so the pairs print in the order the definition declared them.

           A shape check cannot substitute for this. Two tokens with one label are still label=value pairs,
           so the counts-only grammar passes on a note whose figures a reader cannot attribute - the #3159
           lesson in its other direction, a pin over the composed form passing on the part that broke. */
        var totals = new List<KeyValuePair<string, long>>(measurements.Count);
        var rejected = 0;

        foreach (var measurement in measurements)
        {
            /* RejectedLabelCount passes IsValidLabel, so a list assembled by hand could carry it beside a
               genuinely rejected label and render TWO invalid_labels= tokens with two different meanings -
               exactly what the reservation exists to prevent, arriving through the door Measure does not
               guard. Folded into the counter rather than dropped, so the note still records a refusal. */
            if (!IsValidLabel(measurement.Label)
                || string.Equals(measurement.Label, RejectedLabelCount, StringComparison.Ordinal))
            {
                rejected++;
                continue;
            }

            var seen = false;
            for (var i = 0; i < totals.Count; i++)
            {
                if (string.Equals(totals[i].Key, measurement.Label, StringComparison.Ordinal))
                {
                    totals[i] = new KeyValuePair<string, long>(
                        totals[i].Key, totals[i].Value + measurement.Value);
                    seen = true;
                    break;
                }
            }

            if (!seen)
            {
                totals.Add(new KeyValuePair<string, long>(measurement.Label, measurement.Value));
            }
        }

        var builder = new StringBuilder();

        foreach (var (label, value) in totals)
        {
            if (builder.Length > 0)
            {
                builder.Append(' ');
            }

            builder.Append(label)
                .Append('=')
                .Append(value.ToString(CultureInfo.InvariantCulture));
        }

        if (rejected > 0)
        {
            if (builder.Length > 0)
            {
                builder.Append(' ');
            }

            builder.Append(RejectedLabelCount)
                .Append('=')
                .Append(rejected.ToString(CultureInfo.InvariantCulture));
        }

        return builder.Length == 0 ? null : builder.ToString();
    }

    /// <summary>
    /// The grammar's inverse for one label (#3653 A5): reads <c>label=count</c> back out of a stored
    /// <c>collection_log.error_message</c>, bare or <see cref="Compose"/>d behind a host note. True with the count when the
    /// label is present as a whole token, false when absent or only part of a longer token.
    ///
    /// <para>Token-exact because the host half is free prose that can contain <c>=</c>, and a label can be a prefix of another
    /// (<c>candidates</c> of <c>candidates_visible</c>). A token is bounded by a space, the <c>; </c> that
    /// <see cref="EnumeratedCollectorDriver.MergeNotes"/> inserts, or the string ends. A note the store truncated mid-token
    /// reads as absent, not as a partial number. The first reader is <see cref="BaselineDiscontinuities"/>, keying on
    /// <see cref="ServerEpoch.IdentityChangesMeasurement"/>.</para>
    /// </summary>
    public static bool TryReadCount(string? note, string label, out long count)
    {
        count = 0;
        if (string.IsNullOrEmpty(note) || !IsValidLabel(label))
        {
            return false;
        }

        var index = 0;
        while ((index = note.IndexOf(label, index, StringComparison.Ordinal)) >= 0)
        {
            var end = index + label.Length;
            var startsToken = index == 0 || IsTokenBreak(note[index - 1]);
            if (startsToken && end < note.Length && note[end] == '=')
            {
                var digitsStart = end + 1;
                var digitsEnd = digitsStart;
                while (digitsEnd < note.Length && char.IsAsciiDigit(note[digitsEnd]))
                {
                    digitsEnd++;
                }

                if (digitsEnd > digitsStart && (digitsEnd == note.Length || IsTokenBreak(note[digitsEnd])))
                {
                    return long.TryParse(
                        note.AsSpan(digitsStart, digitsEnd - digitsStart),
                        NumberStyles.None,
                        CultureInfo.InvariantCulture,
                        out count);
                }
            }

            index = end;
        }

        return false;
    }

    /// <summary>
    /// Whether the whole <paramref name="note"/> is <see cref="Render"/>'s output and nothing else (#6903): one or more
    /// <c>label=digits</c> pairs separated by single spaces, each label legal by <see cref="IsValidLabel"/>. A
    /// <see cref="Compose"/>d note with a host sentence is not measurement-only, nor is a note cut inside a label or right after
    /// the <c>=</c>. A cut inside a value still reads as digits and passes, a benign count either way. Blank is false:
    /// it is "no note" and the caller handles it.
    ///
    /// <para>Two shapes look like counts and are faults, so this returns false for them: the ring-buffer truncation counts
    /// (<see cref="PerformanceMonitor.Common.RingBufferTruncationNote"/>, which <c>CollectorHealthClassifier.Classify</c> bands
    /// WARNING because the read was blind to the newest events), and a note that
    /// <see cref="PerformanceMonitor.Common.RingBufferLossNote.TryParse"/> reads as lossy (#8146). Any other note of this shape is
    /// what a healthy run leaves, such as the deferred plan fetch's <c>plans_rendered=0</c> pairs. A leading <c>-</c> is not
    /// accepted because nothing emits a negative count, as in <c>CollectorHealthClassifier.HasMeasurements</c>.</para>
    /// </summary>
    public static bool IsMeasurementsOnly(string? note)
    {
        if (string.IsNullOrEmpty(note)
            || PerformanceMonitor.Common.RingBufferTruncationNote.TryParse(note, out _, out _)
            || PerformanceMonitor.Common.RingBufferLossNote.TryParse(note, out _)
            || PerformanceMonitor.Common.DefaultTraceOffNote.TryParse(note))
        {
            return false;
        }

        foreach (var token in note.Split(' '))
        {
            var eq = token.IndexOf('=', StringComparison.Ordinal);
            if (eq <= 0 || eq == token.Length - 1 || !IsValidLabel(token[..eq]))
            {
                return false;
            }

            for (var i = eq + 1; i < token.Length; i++)
            {
                if (!char.IsAsciiDigit(token[i]))
                {
                    return false;
                }
            }
        }

        return true;
    }

    /* The two characters a rendered pair can sit beside: the space Render puts between pairs, and the
       semicolon MergeNotes puts after the host note (its separator is "; ", so the token after it is
       preceded by a space, but the token BEFORE a second MergeNotes join is followed by the semicolon). */
    private static bool IsTokenBreak(char c) => c is ' ' or ';';

    /// <summary>
    /// The host's own note and the definition's measurements as the one string <c>collection_log.error_message</c> takes,
    /// composed through <see cref="EnumeratedCollectorDriver.MergeNotes"/> so the separator matches every other note producer.
    ///
    /// <para>Both hosts read their run note through here (<c>CollectorRunResult.Note</c> and Lite's <c>RunTelemetry.Note</c> are
    /// computed over this call), so a SKU cannot keep the host half and drop the definition half.</para>
    ///
    /// <para>Host note first: it is what an operator scans for, and both hosts truncate this column, so the half that must
    /// survive a cut goes in front.</para>
    /// </summary>
    public static string? Compose(string? hostNote, IReadOnlyList<CollectorMeasurement> measurements) =>
        EnumeratedCollectorDriver.MergeNotes(hostNote, Render(measurements));
}
