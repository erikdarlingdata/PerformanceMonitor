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
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Guards that Lite stays fully theme-able: the Dark, Light, and CoolBreeze dictionaries define the SAME
/// set of resource keys, and every theme token the Lite XAML references resolves in ALL three. This is the
/// automated backstop for "Light / CoolBreeze mode has no missing resources" — e.g. the Slicer keys that
/// once lived only in Dark (#1441) would fail here. Text-parses the XAML (no WPF apartment needed) and
/// locates the Lite project via <see cref="CallerFilePathAttribute"/>.
/// </summary>
public sealed class ThemeCompletenessTests
{
    private static readonly string[] ThemeRelativePaths =
    {
        "Themes/DarkTheme.xaml",
        "Themes/LightTheme.xaml",
        "Themes/CoolBreezeTheme.xaml",
    };

    private static readonly Regex KeyDefinition =
        new("x:Key=\"([A-Za-z_][A-Za-z0-9_]*)\"", RegexOptions.Compiled);

    private static readonly Regex ResourceReference =
        new(@"\{(?:Dynamic|Static)Resource\s+([A-Za-z_][A-Za-z0-9_]*)\s*\}", RegexOptions.Compiled);



    private static HashSet<string> KeysIn(string relativePath)
    {
        var path = Path.Combine(LiteDirectory(), relativePath.Replace('/', Path.DirectorySeparatorChar));
        var text = File.ReadAllText(path);
        return KeyDefinition.Matches(text).Select(m => m.Groups[1].Value).ToHashSet(StringComparer.Ordinal);
    }

    /// <summary>True if any whole path segment is a build-output directory (obj/bin). Segment-based, not a
    /// substring test — a plain Contains("obj") would false-positive on a file such as ObjectBrowser.xaml.</summary>
    private static bool HasBuildOutputSegment(string path) =>
        path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
            .Any(seg => seg.Equals("obj", StringComparison.OrdinalIgnoreCase) ||
                        seg.Equals("bin", StringComparison.OrdinalIgnoreCase));

    /// <summary>The Lite project directory, resolved from this test file's compile-time path (Lite.Tests is a
    /// sibling of the Lite project).</summary>
    private static string LiteDirectory([CallerFilePath] string thisFile = "")
    {
        var testDir = Path.GetDirectoryName(thisFile)!;
        return Path.GetFullPath(Path.Combine(testDir, "..", "Lite"));
    }

    private static string Join(IReadOnlyCollection<string> keys) =>
        keys.Count == 0 ? "(none)" : string.Join(", ", keys);
}
