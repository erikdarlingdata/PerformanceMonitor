/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows.Media;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Where a measured contrast ratio lands against the WCAG 2.x text thresholds. The bands are the three colors the Settings
/// window's Colors section paints its readout in (#3577): green clears AA text (4.5:1), amber clears only the large-text or
/// non-text mark (3:1), red clears neither.
/// </summary>
public enum ContrastBand
{
    /// <summary>Below 3:1 — fails even the non-text marker target.</summary>
    Fail,

    /// <summary>3:1 up to (but not including) 4.5:1 — legible as a marker or large text, not as body text.</summary>
    Marginal,

    /// <summary>4.5:1 or better — WCAG AA for text.</summary>
    Pass,
}

/// <summary>
/// WCAG 2.x relative luminance and contrast ratio, as pure functions over WPF <see cref="Color"/>s (#3577). The tests pin
/// them to published numbers (2.71:1 and 5.39:1 for the Cool Breeze tab, 1.99 to 7.52 for Dark's).
///
/// <para>The formula is WCAG 2.1 section 1.4.3: each sRGB channel is linearised (c/12.92 below 0.03928, else
/// ((c+0.055)/1.055)^2.4), the luminance is the 0.2126 / 0.7152 / 0.0722 weighted sum, and the ratio is
/// (L1 + 0.05) / (L2 + 0.05) with the lighter color on top. Alpha is ignored, since the ratio is defined for opaque colors
/// and every key the Settings readout exposes is opaque.</para>
/// </summary>
public static class WcagContrast
{
    /// <summary>The WCAG AA minimum for ordinary text.</summary>
    public const double TextMinimum = 4.5;

    /// <summary>The WCAG AA minimum for large text and non-text markers (borders, icons, row tints).</summary>
    public const double MarkerMinimum = 3.0;

    /// <summary>Relative luminance of <paramref name="color"/> in [0, 1], alpha ignored.</summary>
    public static double RelativeLuminance(Color color)
    {
        return 0.2126 * Linearise(color.R) + 0.7152 * Linearise(color.G) + 0.0722 * Linearise(color.B);
    }

    /// <summary>
    /// The contrast ratio between two colors, in [1, 21]. Order does not matter — the lighter color is
    /// always the numerator.
    /// </summary>
    public static double Ratio(Color a, Color b)
    {
        var la = RelativeLuminance(a);
        var lb = RelativeLuminance(b);
        var lighter = Math.Max(la, lb);
        var darker = Math.Min(la, lb);
        return (lighter + 0.05) / (darker + 0.05);
    }

    /// <summary>Which of the three readout bands a ratio falls in.</summary>
    public static ContrastBand Band(double ratio)
    {
        if (ratio >= TextMinimum)
        {
            return ContrastBand.Pass;
        }

        return ratio >= MarkerMinimum ? ContrastBand.Marginal : ContrastBand.Fail;
    }

    /// <summary>
    /// The ratio as the Settings readout prints it: two decimals and a ":1", such as "5.39:1". One decimal would round
    /// 4.56 to 4.6 and hide how close it sits to the 4.5 line.
    /// </summary>
    public static string Format(double ratio) =>
        ratio.ToString("0.00", System.Globalization.CultureInfo.InvariantCulture) + ":1";

    private static double Linearise(byte channel)
    {
        var c = channel / 255.0;
        return c <= 0.03928 ? c / 12.92 : Math.Pow((c + 0.055) / 1.055, 2.4);
    }
}
