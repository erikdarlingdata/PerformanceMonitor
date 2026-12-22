/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Guard over Lite's Alert settings save (#1840): every App static the save assigns is also written to settings.json.
/// </summary>
public sealed class AlertSettingsControlWiringTests
{
    public static TheoryData<string, string, string> Windows() => new()
    {
        { "Lite", Path.Combine("Lite", "Windows", "SettingsWindow.xaml.cs"), "LoadAlertSettings" },
        { "Darling", Path.Combine("Darling", "PerformanceMonitor.Darling.Viewer", "SettingsWindow.xaml.cs"), "SeedAlertControlsFrom" }
    };

    /// <summary>
    /// Adding a knob is more than one edit. Lite persists to settings.json rather than a store, and <c>SaveAlertSettings</c>
    /// does both jobs in one method: it copies each control into an <c>App.Alert*</c> static, then writes
    /// those statics into the <c>root[...]</c> JSON document. Forgetting the second line is silent and
    /// survives every manual test — the setting takes effect immediately and only reverts on the NEXT
    /// launch, by which point nobody connects the two. #2391 added four file-growth controls to this
    /// method; this pins that all four (and every sibling) actually reach disk.
    ///
    /// <para>Note this does NOT mean loader/writer key symmetry: the writer parses the existing
    /// settings.json into <c>root</c> and mutates it, so hand-edited keys it never touches are preserved
    /// on save. The invariant is narrower — whatever the UI can CHANGE, the UI must WRITE.</para>
    /// </summary>
    [Fact]
    public void LiteSaveAlertSettings_PersistsEveryStaticItAssigns()
    {
        var source = File.ReadAllText(FindRepoFile(Path.Combine("Lite", "Windows", "SettingsWindow.xaml.cs")));
        /* #5846 split the dialog off SaveAlertSettings: the copy-and-write pairs now live in ApplyAlertSettings. */
        var body = MethodBody(source, "ApplyAlertSettings", "Lite");

        /* "App.Foo =" but not "App.Foo ==" — the assignments the Save button makes. */
        var assigned = Regex.Matches(body, @"App\.(\w+)\s*=(?!=)")
            .Select(m => m.Groups[1].Value)
            .ToHashSet(StringComparer.Ordinal);
        /* #9639: the root[...] writes moved into WriteAlertKeys, shared with update_alert_settings. */
        var writer = MethodBody(source, "WriteAlertKeys", "Lite");
        var persisted = Regex.Matches(body + writer, @"root\[""[^""]+""\]\s*=\s*App\.(\w+)")
            .Select(m => m.Groups[1].Value)
            .ToHashSet(StringComparer.Ordinal);

        Assert.NotEmpty(assigned);

        /* The collections are the legitimate exceptions: each reaches the document as a JsonArray built a
           few lines earlier rather than as a bare "= App.X" assignment. AlertExcludedDatabases was the one;
           #3653 (A5, Q5) added the Long-Running Query opt-out knob's two lists in the same shape, and the
           source pin in Darling.Tests.LongRunningQueryExclusionsTests holds their root["..."] keys.
           AlertCooldownMinutes (#5881) reaches the document from a local the same method sets the static from, so no
           thread can change what is written; SettingsWindowTabsLiteTests checks the value in the root.
           AlertClientTimeoutsEnabled (#5736) reaches the document through App.WriteClientTimeoutsSwitch, which writes it beside
           its on-by-default marker. ClientTimeoutsOnByDefaultSettingsTests checks both keys in a real root and loads
           them back. */
        var unpersisted = assigned.Except(persisted)
            .Except(new[] { "AlertClientTimeoutsEnabled", "AlertExcludedDatabases", "AlertExcludedVolumes", "AlertLongRunningQueryExcludedProgramNamePrefixes", "AlertLongRunningQueryExcludedLogins", "AlertCooldownMinutes" })
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        Assert.True(unpersisted.Count == 0,
            "Lite: ApplyAlertSettings copies these controls into App statics but never writes them to " +
            "settings.json, so the setting applies for this session and silently reverts on next launch: " +
            string.Join(", ", unpersisted));
    }

    private static string MethodBody(string source, string methodName, string app)
    {
        /* Not every anchor returns void — SaveAlertSettings returns bool to report whether it succeeded. */
        var signature = source.IndexOf("void " + methodName, StringComparison.Ordinal);
        if (signature < 0)
        {
            signature = source.IndexOf("bool " + methodName, StringComparison.Ordinal);
        }

        Assert.True(signature >= 0, $"{app}: no method named {methodName} — this guard's anchor moved and it is testing nothing.");

        var open = source.IndexOf('{', signature);
        Assert.True(open >= 0, $"{app}: {methodName} has no body.");

        var depth = 0;
        for (var i = open; i < source.Length; i++)
        {
            if (source[i] == '{') depth++;
            else if (source[i] == '}' && --depth == 0) return source[open..i];
        }

        throw new InvalidOperationException($"{app}: unbalanced braces scanning {methodName}.");
    }

    private static string FindRepoFile(string relativePath)
    {
        var dir = AppContext.BaseDirectory;
        for (var i = 0; i < 8 && dir is not null; i++)
        {
            var candidate = Path.Combine(dir, relativePath);
            if (File.Exists(candidate))
            {
                return candidate;
            }
            dir = Path.GetDirectoryName(dir);
        }

        throw new FileNotFoundException($"Could not locate {relativePath} walking up from {AppContext.BaseDirectory}");
    }
}
