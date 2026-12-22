/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The text a Settings window puts in the box of a double setting (#12646). Save parses the box back, so the text has to
/// carry the whole stored value: a rounded display is a rounded write on the next Save, whichever box was edited.
/// </summary>
public static class SettingsNumberText
{
    /// <summary>The fewest decimals, at least one, that parse back to <paramref name="value"/>. InvariantCulture and never
    /// exponent notation, which is why this counts up "F" precisions instead of using "R" (exponent for small values) or a
    /// custom "0.0##" pattern (15 significant digits at most).</summary>
    public static string Format(double value)
    {
        if (!double.IsFinite(value))
        {
            return value.ToString(CultureInfo.InvariantCulture);
        }

        for (var decimals = 1; ; decimals++)
        {
            var text = value.ToString("F" + decimals.ToString(CultureInfo.InvariantCulture), CultureInfo.InvariantCulture);
            if (double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture) == value)
            {
                return text;
            }
        }
    }
}
