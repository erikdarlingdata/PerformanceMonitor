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
/// One labelled COUNT a collector definition measured (#3161), its only channel into <c>collection_log.error_message</c>.
/// <para><see cref="Value"/> is a <see cref="long"/> so a definition records a measurement, never a verdict that goes
/// stale (#2546). Repeated labels sum through <see cref="CollectorContext.Measure"/>.</para>
/// </summary>
/// <param name="Label">A snake_case count name, see <see cref="CollectorMeasurementNote.IsValidLabel"/>.</param>
/// <param name="Value">The count. Never a verdict, a name, a timestamp or a rendered sentence.</param>
public readonly record struct CollectorMeasurement(string Label, long Value);

/// <summary>
/// Renders <see cref="CollectorMeasurement"/> lists into <c>collection_log.error_message</c> and composes them with the
/// host's note (#3161). The read derives the verdict from the counts.
/// </summary>
public static class CollectorMeasurementNote
{
    /// <summary>
    /// Longest accepted <see cref="CollectorMeasurement.Label"/>. Short enough that no clause fits, which
    /// is the point: the ceiling is part of the grammar rather than a storage concern.
    /// </summary>
    public const int MaxLabelLength = 40;

    /// <summary>
    /// What <see cref="Render"/> reports for a rejected label, so a drop is never silent. Throwing would fail a working
    /// collector over a typo. Reserved: <see cref="CollectorContext.Measure"/> refuses it.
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
    /// Reads <c>label=count</c> back out of a stored note (#3653). Whole tokens only: the host half is free prose and one
    /// label can prefix another. A note truncated mid-token reads as absent.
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
    /// Whether <paramref name="note"/> is <see cref="Render"/>'s output and nothing else (#6903). Blank is false.
    /// <para>Ring-buffer truncation and loss notes and the default-trace-off note look like counts but are faults, so they
    /// are false (#8146).</para>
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
    /// The host's note and the measurements as one string. Both hosts read their run note through here. The host note goes
    /// first because the column is truncated.
    /// </summary>
    public static string? Compose(string? hostNote, IReadOnlyList<CollectorMeasurement> measurements) =>
        EnumeratedCollectorDriver.MergeNotes(hostNote, Render(measurements));
}
