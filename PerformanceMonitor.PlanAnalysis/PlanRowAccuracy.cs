/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The plan viewer's node row line, <c>"{actual} of {expected} ({percent}%)"</c>. <c>ActualRows</c> in
/// showplan XML is a total (across executions and parallel threads) while <c>EstimateRows</c> is per
/// execution, so the expected figure is <see cref="RowEstimateHelper.GetExpectedRows"/>, also a total (#4627).
/// PerformanceStudio#594 prints the same totals.
/// </summary>
public static class PlanRowAccuracy
{
    /// <summary>The most decimals <see cref="FormatActualOfExpected"/> adds to make a label agree with its percentage.</summary>
    private const int MaxAgreementDecimals = 4;

    /// <summary>
    /// The plan node's row line: <c>"{actual} of {expected} ({percent}%)"</c>, both totals. Numbers print as <c>N0</c>.
    /// <list type="bullet">
    /// <item>The percentage is <c>actualRows / expectedRows * 100</c> to a whole number, from the unrounded values. It is
    /// left off (<c>"X of Y"</c>) when <paramref name="expectedRows"/> is not above zero.</item>
    /// <item>If the whole percent of the printed numbers differs from it, the fewest decimals (up to 4) at which they agree
    /// are added. A printed divisor of zero never agrees, and at 4 the search stops even if they differ.</item>
    /// <item>A non-zero value that would print as zero shows its first significant digit, uncapped.</item>
    /// <item>Only <c>N</c> formats are used, so no exponent prints. Culture follows <paramref name="provider"/>,
    /// the current culture by default.</item>
    /// </list>
    /// </summary>
    public static string FormatActualOfExpected(double actualRows, double expectedRows, IFormatProvider? provider = null)
    {
        provider ??= CultureInfo.CurrentCulture;

        var showPercent = expectedRows > 0;
        var percent = showPercent ? WholePercent(actualRows, expectedRows, provider) : "";

        var actualText = "";
        var expectedText = "";
        for (var decimals = 0; decimals <= MaxAgreementDecimals; decimals++)
        {
            actualText = PrintRows(actualRows, decimals, provider);
            expectedText = PrintRows(expectedRows, decimals, provider);

            if (!showPercent || PrintedNumbersGive(percent, actualText, expectedText, provider))
                break;
        }

        return showPercent
            ? string.Concat(actualText, " of ", expectedText, " (", percent, "%)")
            : string.Concat(actualText, " of ", expectedText);
    }

    private static string WholePercent(double actualRows, double expectedRows, IFormatProvider provider)
        => (actualRows / expectedRows * 100).ToString("F0", provider);

    /// <summary>
    /// One row count as text: a whole number is always <c>N0</c>, any other number <c>N{decimals}</c>. A non-zero
    /// value that would print as zero is reprinted to its first significant digit instead.
    /// </summary>
    private static string PrintRows(double value, int decimals, IFormatProvider provider)
    {
        var text = value.ToString(Math.Floor(value) == value ? "N0" : NFormat(decimals), provider);

        if (value != 0 && double.IsFinite(value)
            && double.TryParse(text, NumberStyles.Number, provider, out var printed) && printed == 0)
        {
            var firstSignificantDecimals = -(int)Math.Floor(Math.Log10(Math.Abs(value)));
            text = value.ToString(NFormat(firstSignificantDecimals), provider);
        }

        return text;
    }

    /// <summary>True when the whole percent of the two printed numbers is the printed percentage.</summary>
    private static bool PrintedNumbersGive(string percent, string actualText, string expectedText, IFormatProvider provider)
    {
        if (!double.TryParse(actualText, NumberStyles.Number, provider, out var printedActual)
            || !double.TryParse(expectedText, NumberStyles.Number, provider, out var printedExpected))
        {
            return false;
        }

        // A printed divisor of zero gives NaN or Infinity, which never equals a percentage.
        var printedPercent = printedActual / printedExpected * 100;
        return double.IsFinite(printedPercent) && printedPercent.ToString("F0", provider) == percent;
    }

    private static string NFormat(int decimals) => string.Create(CultureInfo.InvariantCulture, $"N{decimals}");
}
