/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The "Custom" entry of a combo of time presets (#12805): while it is chosen, a box takes a local date and time in the current culture.
/// The box opens with the moment of the entry chosen before it.
/// </summary>
public sealed class CustomTimeEntry
{
    private readonly ComboBox _combo;
    private readonly ComboBoxItem _custom;
    private readonly FrameworkElement _panel;
    private readonly TextBox _box;
    private readonly Func<int, DateTime?> _momentOf;
    private DateTime? _filled;
    private string _filledText = "";

    /// <param name="momentOf">The UTC moment the entry at an index stands for, or null for none.</param>
    public CustomTimeEntry(ComboBox combo, ComboBoxItem custom, FrameworkElement panel, TextBlock hint, TextBox box, Func<int, DateTime?> momentOf)
    {
        ArgumentNullException.ThrowIfNull(hint);
        _combo = combo ?? throw new ArgumentNullException(nameof(combo));
        _custom = custom ?? throw new ArgumentNullException(nameof(custom));
        _panel = panel ?? throw new ArgumentNullException(nameof(panel));
        _box = box ?? throw new ArgumentNullException(nameof(box));
        _momentOf = momentOf ?? throw new ArgumentNullException(nameof(momentOf));
        hint.Text = $"Local time. Example: {Example(CultureInfo.CurrentCulture)}";
        _combo.SelectionChanged += OnSelectionChanged;
    }

    public bool IsChosen => ReferenceEquals(_combo.SelectedItem, _custom);

    /// <summary>The typed moment in UTC, or the sentence that refuses it. <paramref name="label"/> is the field's name on screen.</summary>
    public (DateTime? Utc, string? Error) Resolve(string label)
    {
        /* The text has no seconds and cannot tell the two passes of a repeated hour apart, so untouched text keeps the exact moment. */
        if (_filled is { } filled && _box.Text == _filledText)
            return (filled, null);
        return Parse(_box.Text, label, CultureInfo.CurrentCulture, TimeZoneInfo.Local);
    }

    /// <summary>Reads a date and time on <paramref name="zone"/>'s clock. Text that names its own zone keeps it.</summary>
    public static (DateTime? Utc, string? Error) Parse(string? text, string label, CultureInfo culture, TimeZoneInfo zone)
    {
        ArgumentNullException.ThrowIfNull(culture);
        ArgumentNullException.ThrowIfNull(zone);
        /* DateTime fills in today or midnight for a missing half, which is a moment nobody typed. */
        if (DateOnly.TryParse(text, culture, DateTimeStyles.AllowWhiteSpaces, out _)
            || TimeOnly.TryParse(text, culture, DateTimeStyles.AllowWhiteSpaces, out _)
            || !DateTime.TryParse(text, culture, DateTimeStyles.AllowWhiteSpaces | DateTimeStyles.RoundtripKind, out var typed))
        {
            return (null, $"{label} needs a local date and time, for example {Example(culture)}.");
        }

        if (typed.Kind != DateTimeKind.Unspecified)
            return (typed.ToUniversalTime(), null);
        if (zone.IsInvalidTime(typed))
            return (null, $"{label} is a local time that the clock change skips, so pick another time.");

        /* A repeated hour means its first pass, as a browser reads the web form's box. */
        var offset = zone.GetUtcOffset(typed);
        if (zone.IsAmbiguousTime(typed))
        {
            foreach (var candidate in zone.GetAmbiguousTimeOffsets(typed))
                offset = candidate > offset ? candidate : offset;
        }

        return (new DateTimeOffset(typed, offset).UtcDateTime, null);
    }

    /// <summary>The refusal for an expiry that has passed, or null.</summary>
    public static string? PastRefusal(DateTime? utc, string label, DateTime nowUtc) =>
        utc <= nowUtc ? $"{label} is in the past, so pick a later time." : null;

    private static string Example(CultureInfo culture) => new DateTime(2026, 12, 26, 6, 0, 0).ToString("g", culture);

    private void OnSelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsChosen && e.RemovedItems.Count > 0 && _momentOf(_combo.Items.IndexOf(e.RemovedItems[0])) is { } moment)
        {
            _filled = moment;
            _filledText = moment.ToLocalTime().ToString("g", CultureInfo.CurrentCulture);
            _box.Text = _filledText;
        }

        _panel.Visibility = IsChosen ? Visibility.Visible : Visibility.Collapsed;
    }
}
