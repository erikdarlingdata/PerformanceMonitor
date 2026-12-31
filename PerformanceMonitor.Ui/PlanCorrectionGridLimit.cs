/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>The note over a full Plan Corrections grid (#13802). The grid has one row for each recommendation, so a full page
/// leaves out recommendations and not a part of the time range.</summary>
public static class PlanCorrectionGridLimit
{
    public static string Text(int cap) => string.Create(CultureInfo.CurrentCulture,
        $"Showing only the {cap:N0} recommendations seen last, the most this grid lists. Pick a shorter range or fewer databases to see others.");

    /// <summary>Shows the note when <paramref name="rows"/> filled <paramref name="cap"/>, and says whether it did. The caller has set
    /// the banner for this read: a data-start notice already in it stays, with the note after it.</summary>
    public static bool Show(TextBlock banner, int rows, int cap)
    {
        System.ArgumentNullException.ThrowIfNull(banner);
        if (rows < cap)
        {
            return false;
        }

        var note = Text(cap);
        /* Two refreshes can end one after the other, so the note is added once. */
        if (banner.Visibility != Visibility.Visible)
        {
            banner.Text = note;
        }
        else if (!banner.Text.EndsWith(note, System.StringComparison.Ordinal))
        {
            banner.Text += " · " + note;
        }

        banner.Visibility = Visibility.Visible;
        return true;
    }
}
