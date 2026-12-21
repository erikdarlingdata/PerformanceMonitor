/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Extracts the numeric half of an alert's display text for the history stores' fallback path (#1830). A plain
/// <c>double.TryParse(text.TrimEnd('%'))</c> fails on a decorated value such as <c>"87% (Total CPU)"</c> and its
/// <c>: 0</c> arm stored 0 for every High CPU alert. Producers should pass real numerics on the
/// <c>AlertOutcome</c>. This parser keeps a text-only alert from coining a silent 0.
///
/// <para>Parses with <see cref="CultureInfo.CurrentCulture"/> on purpose: producers format display text with
/// CurrentCulture, so a de-DE <c>"92,5%"</c> must parse as 92.5. InvariantCulture would break those locales.</para>
///
/// <para>Grouped numbers are understood. <c>AlertContextBuilders</c> formats detail fields with <c>"N0"</c>, and
/// an en-US <c>"1,234"</c> would otherwise store 1. In de-DE the group separator is <c>.</c>, so
/// <c>"1.234"</c> would too.</para>
/// </summary>
public static class AlertValueParser
{
    /// <summary>
    /// The first number appearing ANYWHERE in <paramref name="text"/> (sign, digits, culture group separators,
    /// culture decimal separator; anything before or after it is ignored), or <paramref name="fallback"/> when
    /// the text carries no digit at all (state strings like <c>"PRIMARY"</c>, since the history column is NOT NULL).
    ///
    /// <para>Anywhere, not "leading" (#1881): the scan skips non-digits, so <c>"PostgreSQL 18"</c> yields 18 and
    /// <c>"Sales2024"</c> yields 2024. It is not tightened because <c>Store Disk Pressure</c>'s text is
    /// <c>"The monitor store's disk volume has only 7% free (…)"</c>, where the percent-free does not lead and a
    /// stored 0 would mean a FULL volume. Instead a measurement metric passes
    /// <c>AlertOutcome.NumericCurrentValue</c>, and a STATE metric passes an explicit 0 and joins
    /// <c>AlertMetricClassifier.IsStateOnly</c>, so neither reaches this scan.</para>
    /// </summary>
    public static double ParseOrDefault(string? text, double fallback = 0)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return fallback;
        }

        var culture = CultureInfo.CurrentCulture;
        var decimalSeparator = culture.NumberFormat.NumberDecimalSeparator;
        var groupSeparator = culture.NumberFormat.NumberGroupSeparator;

        /* Scan to the first digit (skipping a directly-attached sign), then take digits, whole group
           separators, and at most one decimal separator. Char-scan rather than regex: the separators
           are culture-dependent and the inputs are short. */
        var span = text.AsSpan();
        for (int start = 0; start < span.Length; start++)
        {
            bool signed = (span[start] == '-' || span[start] == '+')
                && start + 1 < span.Length && char.IsAsciiDigit(span[start + 1]);
            if (!signed && !char.IsAsciiDigit(span[start]))
            {
                continue;
            }

            int digitsStart = signed ? start + 1 : start;
            int end = digitsStart;
            bool seenSeparator = false;
            bool seenGroup = false;
            while (end < span.Length)
            {
                if (char.IsAsciiDigit(span[end]))
                {
                    end++;
                    continue;
                }

                if (!seenSeparator
                    && span.Slice(end).StartsWith(decimalSeparator, StringComparison.Ordinal)
                    && end + decimalSeparator.Length < span.Length
                    && char.IsAsciiDigit(span[end + decimalSeparator.Length]))
                {
                    seenSeparator = true;
                    end += decimalSeparator.Length;
                    continue;
                }

                /* The LEADING run has to be a valid first group too (1-3 digits), or "1234,567" would fuse
                   into 1234567 — a new way to join two adjacent numbers, which is the exact thing the
                   strictness below exists to prevent, and worse than the 1234 it returned before grouping
                   was handled at all. Only the first separator needs the check: every later run is exactly
                   three digits because IsGroup already required it. The bound is on GROUPS only — a plain
                   "1234.56" has no group separator and is untouched. */
                if (!seenSeparator
                    && (seenGroup || end - digitsStart is >= 1 and <= GroupSize)
                    && IsGroup(span, end, groupSeparator))
                {
                    seenGroup = true;
                    end += groupSeparator.Length + GroupSize;
                    continue;
                }

                break;
            }

            return double.TryParse(span[start..end], NumberStyles.Float | NumberStyles.AllowThousands, culture, out var value)
                ? value
                : fallback;
        }

        return fallback;
    }

    /// <summary>
    /// What an alert-history store writes into its NOT NULL <c>current_value</c> / <c>threshold_value</c>
    /// column: the producer's numeric when it supplied one, else the fallback parse of the display text. Shared
    /// by Lite's <c>DuckDbAlertHistoryStore</c> and Darling's <c>PgAlertHistoryStore</c> so the two cannot drift
    /// on whether a row stores a measurement or a coincidence (#1881).
    /// </summary>
    public static double ResolveStoredValue(double? numericValue, string? displayText) =>
        numericValue ?? ParseOrDefault(displayText);

    /// <summary>Digits per group. Every culture this ships to groups by three.</summary>
    private const int GroupSize = 3;

    /// <summary>
    /// Whether a WELL-FORMED group boundary starts at <paramref name="at"/>: the culture's group separator
    /// followed by exactly <see cref="GroupSize"/> digits and then a non-digit.
    ///
    /// <para>.NET's <c>AllowThousands</c> does not validate group placement (<c>double.Parse("1,2,3", en-US)</c>
    /// returns 123), so trusting it would fuse any comma-joined list into one number. Requiring a full group
    /// reads <c>"1,234"</c> as 1234 while <c>"1,5"</c>, <c>"55,66"</c> and <c>"1,2,3"</c> stop at the first run.
    /// Cultures that group by other than three (hi-IN) keep the leading run.</para>
    /// </summary>
    private static bool IsGroup(ReadOnlySpan<char> span, int at, string groupSeparator)
    {
        if (groupSeparator.Length == 0 || !span.Slice(at).StartsWith(groupSeparator, StringComparison.Ordinal))
        {
            return false;
        }

        int digits = at + groupSeparator.Length;
        if (digits + GroupSize > span.Length)
        {
            return false;
        }

        for (int i = digits; i < digits + GroupSize; i++)
        {
            if (!char.IsAsciiDigit(span[i]))
            {
                return false;
            }
        }

        return digits + GroupSize == span.Length || !char.IsAsciiDigit(span[digits + GroupSize]);
    }
}
