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
/// Extracts the number from an alert's display text for the history stores' fallback (#1830), since a plain
/// <c>double.TryParse</c> fails on <c>"87% (Total CPU)"</c> and would store 0. Producers should pass real numerics
/// on <c>AlertOutcome</c>.
///
/// <para>Uses <see cref="CultureInfo.CurrentCulture"/> because producers format with it (de-DE <c>"92,5%"</c>).
/// Grouped numbers are understood: <c>"N0"</c> output like <c>"1,234"</c> would otherwise store 1.</para>
/// </summary>
public static class AlertValueParser
{
    /// <summary>
    /// The first number ANYWHERE in <paramref name="text"/> (sign, digits, culture group and decimal separators), or
    /// <paramref name="fallback"/> with no digit (state strings like <c>"PRIMARY"</c>; the column is NOT NULL).
    ///
    /// <para>Anywhere, not leading (#1881): <c>"PostgreSQL 18"</c> yields 18. It stays loose because Store Disk
    /// Pressure's text has its percent-free mid-sentence, and a stored 0 would mean a FULL volume. Measurement metrics
    /// pass <c>AlertOutcome.NumericCurrentValue</c>, and STATE metrics pass 0 and join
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
    /// Whether a well-formed group starts at <paramref name="at"/>: the group separator, exactly
    /// <see cref="GroupSize"/> digits, then a non-digit. <c>AllowThousands</c> does not validate placement
    /// (<c>"1,2,3"</c> parses as 123), so <c>"1,5"</c>, <c>"55,66"</c> and <c>"1,2,3"</c> stop at the first run.
    /// Cultures that group by other than three (hi-IN) keep the leading run.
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
