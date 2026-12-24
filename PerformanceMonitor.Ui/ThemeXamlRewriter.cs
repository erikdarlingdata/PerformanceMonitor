/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using System.Windows.Media;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Rewrites a theme dictionary's <c>&lt;Color&gt;</c> declarations in its XAML text, which <see cref="ThemeManager.Apply"/>
/// then parses (#3577).
///
/// <para>Not a merged override dictionary: WPF resolves a <c>StaticResource</c> inside a compiled dictionary to the object
/// at load, so redefining a key reaches only <c>DynamicResource</c> consumers. Nor mutating loaded brushes: values realised
/// from <c>Application.Resources</c> are frozen (<c>ResourceDictionary.SealValue</c>).</para>
///
/// <para>So each app also embeds its theme files as plain text to rewrite before parsing.
/// <see cref="BrushDependencies"/> derives the color to brush map only so tests can prove every dependency is honoured.</para>
/// </summary>
public static class ThemeXamlRewriter
{
    /// <summary>
    /// A palette color declaration: <c>&lt;Color x:Key="AccentColor"&gt;#2eaef1&lt;/Color&gt;</c>. Tolerates the files'
    /// whitespace variation and requires the element form, which a test pins for every color.
    /// </summary>
    public static readonly Regex ColorDeclaration = new(
        @"<Color\s+x:Key=""(?<key>[A-Za-z_][A-Za-z0-9_]*)""\s*>\s*(?<value>[^<]*?)\s*</Color>",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// A brush declared from a palette color: <c>&lt;SolidColorBrush x:Key="AccentBrush"
    /// Color="{StaticResource AccentColor}" …/&gt;</c>. The key is a plain name or an <c>{x:Static SystemColors.…Key}</c>,
    /// so the key group is whatever sits inside the quotes.
    /// </summary>
    public static readonly Regex BrushFromColor = new(
        @"<SolidColorBrush\s+x:Key=""(?<brush>[^""]+)""[^>]*?Color=""\{StaticResource\s+(?<color>[A-Za-z_][A-Za-z0-9_]*)\s*\}""",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The theme's <c>&lt;Color&gt;</c> declarations as written: key → the hex text between the tags.
    /// The stock palette, read from the same text the regeneration rewrites.
    /// </summary>
    public static Dictionary<string, string> DeclaredColors(string xaml)
    {
        ArgumentNullException.ThrowIfNull(xaml);

        var colors = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Match m in ColorDeclaration.Matches(xaml))
        {
            colors[m.Groups["key"].Value] = m.Groups["value"].Value;
        }

        return colors;
    }

    /// <summary>
    /// Every brush the theme derives from a palette color: brush key → color key. Derived from the XAML,
    /// never hand-listed, so the tests that use it cannot rot ahead of the files.
    /// </summary>
    public static Dictionary<string, string> BrushDependencies(string xaml)
    {
        ArgumentNullException.ThrowIfNull(xaml);

        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Match m in BrushFromColor.Matches(xaml))
        {
            map[m.Groups["brush"].Value] = m.Groups["color"].Value;
        }

        return map;
    }

    /// <summary>
    /// The theme text with each overridden <c>&lt;Color&gt;</c> declaration's value replaced. Keys not in the text are reported
    /// through <paramref name="warn"/> and skipped. Only the first declaration of a key is rewritten, as the files declare each once.
    /// </summary>
    public static string Rewrite(string xaml, IReadOnlyDictionary<string, Color> overrides, Action<string>? warn)
    {
        ArgumentNullException.ThrowIfNull(xaml);
        ArgumentNullException.ThrowIfNull(overrides);

        var text = xaml;
        foreach (var (key, color) in overrides)
        {
            var declaration = new Regex(
                @"(<Color\s+x:Key=""" + Regex.Escape(key) + @"""\s*>)\s*[^<]*?\s*(</Color>)",
                RegexOptions.CultureInvariant);

            var hex = ThemeColorOverrides.ToHex(color);
            if (!declaration.IsMatch(text))
            {
                warn?.Invoke($"The theme declares no <Color x:Key=\"{key}\">, so the override {hex} for it has nowhere to land and is skipped.");
                continue;
            }

            text = declaration.Replace(text, m => m.Groups[1].Value + hex + m.Groups[2].Value, count: 1);
        }

        return text;
    }
}
