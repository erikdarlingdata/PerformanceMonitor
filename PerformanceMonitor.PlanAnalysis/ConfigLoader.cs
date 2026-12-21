/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Ported from erikdarlingdata/PerformanceStudio dev (85492a1) <c>src/PlanViewer.Core/Services/ConfigLoader.cs</c>:
/// the JSON options and the malformed-file fallback for <see cref="AnalyzerConfig"/>. Unlike PS's <c>Load</c>, this
/// type does NOT probe <c>./.planview.json</c> or <c>~/.planview.json</c>, which would couple PM to another product's
/// file convention. Each host resolves its own file and hands the text or path to <see cref="Parse"/> /
/// <see cref="LoadFile"/>.
/// </summary>
public static class ConfigLoader
{
    private static readonly JsonSerializerOptions s_jsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    /// <summary>
    /// Parses an <c>analyzer</c> JSON fragment (<c>{ "rules": { "disabled": [...], "severity_overrides": {...} } }</c>)
    /// into an <see cref="AnalyzerConfig"/>. A malformed or empty document returns <see cref="AnalyzerConfig.Default"/>
    /// rather than throwing, because callers pass a section pulled out of a larger host config.
    /// </summary>
    public static AnalyzerConfig Parse(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
            return AnalyzerConfig.Default;

        try
        {
            var config = JsonSerializer.Deserialize<AnalyzerConfig>(json, s_jsonOptions);
            return config ?? AnalyzerConfig.Default;
        }
        catch (JsonException)
        {
            return AnalyzerConfig.Default;
        }
    }

    /// <summary>
    /// Reads and parses <paramref name="path"/> like <see cref="Parse"/>. A missing or unreadable file returns
    /// <see cref="AnalyzerConfig.Default"/> (PS's <c>Load</c> throws), since callers never pass a user-supplied path
    /// and a missing file means "no analyzer section".
    /// </summary>
    public static AnalyzerConfig LoadFile(string path)
    {
        try
        {
            if (!System.IO.File.Exists(path))
                return AnalyzerConfig.Default;

            return Parse(System.IO.File.ReadAllText(path));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return AnalyzerConfig.Default;
        }
    }
}
