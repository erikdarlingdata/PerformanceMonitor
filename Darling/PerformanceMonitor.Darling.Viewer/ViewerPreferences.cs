/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's per-user preferences: persisted defaults that seed a new server tab's toolbar (ViewerServerTab.TimeRange.cs).
/// Separate from <see cref="ViewerSettings"/>, which reads the service's darling.json. Values are the toolbar combos' own
/// indices (the Settings window uses the same item order), so seeding is a direct assignment. Out-of-range values are
/// clamped on load (<see cref="Normalize"/>), so a hand-edited or forward-version file never leaves a combo unselected.
/// </summary>
public sealed class ViewerPreferences
{
    /* The historical toolbar defaults (the XAML SelectedIndex / IsChecked values these settings replace):
       time-range index 3 = "Last 24 hours", auto-refresh ON, interval index 1 = "1m". A default-constructed
       ViewerPreferences therefore reproduces the pre-settings behavior exactly. */
    internal const int DefaultTimeRangeIndexValue = 3;
    internal const int DefaultAutoRefreshIntervalIndexValue = 1;

    /* The toolbar's time-range combo lists 1h / 4h / 12h / 24h / 7d / Custom; a persisted DEFAULT only
       covers the five presets (0..4) — "Custom Range" needs concrete From/To dates that make no sense as a
       standing default, so it is intentionally not offered here. The interval combo lists 30s / 1m / 5m (0..2). */
    internal const int MaxTimeRangeIndex = 4;
    internal const int MaxAutoRefreshIntervalIndex = 2;

    /// <summary>LEGACY default time window for a newly-opened server tab: 0=1h, 1=4h, 2=12h, 3=24h, 4=7d. Kept so a file
    /// written before the shared time range picker (#5562) still opens on the same range, and so a file written now
    /// still opens on an older build (the nearest of the five). <see cref="DefaultTimeRange"/> wins when it holds a range.</summary>
    public int DefaultTimeRangeIndex { get; set; } = DefaultTimeRangeIndexValue;

    /// <summary>The default time window as the picker names it (#5562): a rolling length ("4h", "1w", "1mo") or a calendar
    /// period ("today", "previous-week"). Null or unrecognised means the legacy <see cref="DefaultTimeRangeIndex"/> decides.
    /// A fixed or since range is never kept here: like Custom, it names concrete instants that make no sense as a standing
    /// default.</summary>
    public string? DefaultTimeRange { get; set; }

    /// <summary>Whether a newly-opened server tab starts with auto-refresh running.</summary>
    public bool AutoRefreshEnabled { get; set; } = true;

    /// <summary>Default auto-refresh cadence for a newly-opened server tab: 0=30s, 1=1m, 2=5m.</summary>
    public int AutoRefreshIntervalIndex { get; set; } = DefaultAutoRefreshIntervalIndexValue;

    /// <summary>
    /// Collapsed sidebar tag groups, as <c>FleetGroupKey</c> storage strings ("Favorites", "Untagged", "Tag:{id}").
    /// Unknown or stale entries are ignored on load.
    /// </summary>
    public List<string> CollapsedFleetGroups { get; set; } = new();

    /// <summary>
    /// Clamps the two index values to their defaults when outside the combos' ranges (a corrupt, hand-edited or
    /// forward-version file), and returns this instance.
    /// </summary>
    internal ViewerPreferences Normalize()
    {
        if (DefaultTimeRangeIndex < 0 || DefaultTimeRangeIndex > MaxTimeRangeIndex)
        {
            DefaultTimeRangeIndex = DefaultTimeRangeIndexValue;
        }

        /* #5562: the string id wins when it names a range a default can be; otherwise it is rebuilt from the legacy index
           (an old file, or a hand edit to something unknown), so the two always agree on what a new tab opens on. */
        var chosen = ViewerTimeRangeWindow.DefaultFor(this);
        DefaultTimeRange = chosen.Id;
        DefaultTimeRangeIndex = ViewerTimeRangeWindow.ToLegacyIndex(chosen);

        if (AutoRefreshIntervalIndex < 0 || AutoRefreshIntervalIndex > MaxAutoRefreshIntervalIndex)
        {
            AutoRefreshIntervalIndex = DefaultAutoRefreshIntervalIndexValue;
        }

        return this;
    }
}

/// <summary>
/// Loads and saves <see cref="ViewerPreferences"/> as JSON at %APPDATA%\PerformanceMonitorDarling\viewer-preferences.json,
/// with defaults for a missing or corrupt file. The Roaming root keeps it apart from the service's machine-wide
/// %ProgramData% data. The path is injectable so tests use a temp file.
/// </summary>
public sealed class ViewerPreferencesStore
{
    private static readonly JsonSerializerOptions s_jsonOptions = new() { WriteIndented = true };

    /// <summary>The <see cref="ViewerLogger"/> source every diagnostic from this store is filed under.</summary>
    private const string LogSource = "ViewerPreferencesStore";

    private readonly string _filePath;

    /// <param name="filePath">Override the on-disk location (tests pass a temp file); null uses <see cref="DefaultFilePath"/>.</param>
    public ViewerPreferencesStore(string? filePath = null)
    {
        _filePath = filePath ?? DefaultFilePath();
    }

    /// <summary>The resolved settings file path (surfaced mainly so tests and diagnostics can name it).</summary>
    public string FilePath => _filePath;

    /// <summary>
    /// What the last <see cref="Load"/> found. Same split as <see cref="ViewerAppSettingsStore.LastLoadState"/>: a missing
    /// file is a first run and stays silent, a present unreadable one is a configuration being ignored.
    /// </summary>
    public SettingsFileState LastLoadState { get; private set; } = SettingsFileState.Absent;

    /// <summary>Why the last <see cref="Load"/> could not read the file, or null when it could.</summary>
    public string? LastLoadProblem { get; private set; }

    /// <summary>
    /// The settings the last <see cref="Load"/> could not read, by name (#2456). Non-empty means the rest of the file
    /// loaded and only these reverted to defaults, which <see cref="LastLoadProblem"/> alone cannot say.
    /// </summary>
    public IReadOnlyList<SettingsMemberProblem> LastLoadUnreadableMembers { get; private set; } =
        Array.Empty<SettingsMemberProblem>();

    /// <summary>%APPDATA%\PerformanceMonitorDarling\viewer-preferences.json.</summary>
    public static string DefaultFilePath()
    {
        var directory = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData),
            "PerformanceMonitorDarling");
        return Path.Combine(directory, "viewer-preferences.json");
    }

    /// <summary>
    /// Reads the preferences, returning defaults for a missing or unreadable file. Values are clamped. An unreadable
    /// file is reported, not treated as absent (#2434).
    /// </summary>
    public ViewerPreferences Load()
    {
        var read = ViewerSettingsFile.Load<ViewerPreferences>(_filePath, LogSource, s_jsonOptions);
        LastLoadState = read.State;
        LastLoadProblem = read.Problem;
        LastLoadUnreadableMembers = read.UnreadableMembers ?? Array.Empty<SettingsMemberProblem>();
        return read.Value!.Normalize();
    }

    /// <summary>
    /// Writes the preferences as indented JSON and returns whether the write happened. Collapsing a sidebar group
    /// rewrites the whole file, so an unreadable file is copied aside first and a refusal is reported (#2434).
    /// </summary>
    public bool Save(ViewerPreferences preferences)
    {
        ArgumentNullException.ThrowIfNull(preferences);

        return ViewerSettingsFile.Save(_filePath, preferences, LogSource, s_jsonOptions);
    }
}
