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
using System.Text.Json;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// <c>Lite\config\settings.sample.json</c>, the commented reference for settings.json that ships beside the exe
/// (#2418), parses as commented JSON and names each key once.
/// </summary>
public sealed class SettingsSampleTests
{
    [Fact]
    public void Sample_ParsesAsCommentedJson_WithNoDuplicateKeys()
    {
        using var doc = ParseSample();

        var seen = new HashSet<string>(StringComparer.Ordinal);
        var duplicates = doc.RootElement
            .EnumerateObject()
            .Where(p => !seen.Add(p.Name))
            .Select(p => p.Name)
            .ToList();

        Assert.True(
            duplicates.Count == 0,
            "config\\settings.sample.json repeats keys: " + string.Join(", ", duplicates)
                + ". A duplicate silently documents two different defaults for one setting.");
    }

    private static JsonDocument ParseSample()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "settings.sample.json");
        Assert.True(
            File.Exists(path),
            "settings.sample.json was not copied beside the test binary — check the csproj None/Link item.");

        /* The sample is JSONC on purpose: the comments ARE the documentation. Lite's own loader parses
           settings.json with default options and would reject them, which is why the sample's header
           says to copy keys out of it rather than the file itself. */
        return JsonDocument.Parse(
            File.ReadAllText(path),
            new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = false });
    }
}
