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
/// The one read and the one write behind the viewer's per-user JSON settings files (viewer-settings.json,
/// viewer-preferences.json and <see cref="ViewerServerStore"/>'s registry), on the shared <see cref="SettingsFileGuard"/> (#2434).
/// <para>A present but unreadable file is always reported to <see cref="ViewerLogger"/> (a <c>Debug.WriteLine</c> is compiled out of
/// Release). Nothing replaces a file it could not read until a copy exists: when the copy cannot be made, the save is refused.
/// Otherwise a load that fell back to defaults, followed by any save, would overwrite every setting with a default.</para>
/// <para>An absent file is silent on both paths: a first run has nothing to preserve.</para>
/// </summary>
internal static class ViewerSettingsFile
{
    /// <summary>
    /// The (file, problem) pairs already reported this session, so one broken file is one log line. Several callers read each
    /// file (theme, MainWindow, Settings window, migration), so an unreported duplicate would log the same ERROR five times.
    /// Keyed on the problem too: a file that breaks in a new way is reported again.
    /// </summary>
    private static readonly HashSet<string> s_reported = new(StringComparer.Ordinal);

    private static bool FirstReportOf(string filePath, string? problem)
    {
        lock (s_reported)
        {
            return s_reported.Add($"{filePath}|{problem}");
        }
    }

    /// <summary>
    /// Reads <paramref name="filePath"/> into <typeparamref name="T"/>, or a default instance when nothing is usable. The
    /// returned <c>State</c> tells a caller whether the defaults are a first run or an unreadable file still on disk. The log
    /// line for the unreadable case is written here.
    /// </summary>
    internal static SettingsObjectRead<T> Load<T>(string filePath, string logSource, JsonSerializerOptions options)
        where T : class, new()
    {
        var read = SettingsFileGuard.ReadObject<T>(filePath, options);

        if (read.State == SettingsFileState.Unreadable && FirstReportOf(filePath, read.Problem))
        {
            /* Two different facts, so two different sentences. A file the reader could not use AT ALL costs
               every setting in it; a file it read after dropping named members costs only those. Saying the
               first when the second is true is the overstatement #2456 was filed to end — and saying the
               second when the first is true would be worse, because it implies the rest survived. */
            ViewerLogger.Error(logSource,
                read.UnreadableMembers is { Count: > 0 }
                    ? $"'{filePath}': {read.Problem}. Every other setting in the file loaded normally. " +
                      "The file has not been changed; the next save copies it aside before replacing it."
                    : $"'{filePath}' could not be read ({read.Problem}), so every setting it holds is at " +
                      "its default for this session. The file has not been changed; the next save copies " +
                      "it aside before replacing it.");
        }

        return read.Value is null ? read with { Value = new T() } : read;
    }

    /// <summary>
    /// Serializes <paramref name="value"/> over <paramref name="filePath"/> and returns whether it reached disk.
    /// <para>This is a whole-object replacement, so a caller must be able to tell a failed save from a good one. Every failure
    /// is logged and reported, and it returns false rather than throwing because its callers (a dropdown change, a sidebar group
    /// collapsing) do not wrap it and a full disk should not take the viewer down.</para>
    /// </summary>
    internal static bool Save<T>(string filePath, T value, string logSource, JsonSerializerOptions options)
        where T : class
    {
        var permit = SettingsFileGuard.PermitReplace<T>(filePath, DateTime.Now, options);

        if (!permit.Allowed)
        {
            ViewerLogger.Error(logSource,
                $"'{filePath}' could not be read ({permit.Problem}) and no copy of it could be made, so " +
                "it has been left untouched rather than overwritten with defaults, and nothing was saved. " +
                "Fix the file, or move it aside by hand, and try again.");
            return false;
        }

        if (permit.QuarantinedTo is not null)
        {
            /* Deliberately does not claim WHAT the replacement is written from. Since #2456 that depends on
               how much of the file the load recovered — everything but the named members, or nothing at all
               — and this permit is asked at save time by a caller holding an object it did not necessarily
               load. The one fact that matters here is true either way: the original bytes are in the copy. */
            ViewerLogger.Warn(logSource,
                $"'{Path.GetFileName(filePath)}' could not be read ({permit.Problem}), so this save " +
                "replaces it. The unreadable original was copied to " +
                $"'{Path.GetFileName(permit.QuarantinedTo)}' first. The settings it held are recoverable " +
                "from there.");
        }

        try
        {
            var directory = Path.GetDirectoryName(filePath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            /* Temp file then move (as ViewerPasswordKeyPins does), so a crash or power loss mid-write leaves
               the previous file whole instead of a truncated one that reads back as empty (#7209). */
            var temp = filePath + ".tmp";
            File.WriteAllText(temp, JsonSerializer.Serialize(value, options));
            File.Move(temp, filePath, overwrite: true);
            return true;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error(logSource, $"'{filePath}' could not be written, so nothing was saved", ex);
            return false;
        }
    }
}
