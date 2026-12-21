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
/// Turns a theme dictionary's XAML text plus color overrides into the XAML text of the same dictionary with those
/// <c>&lt;Color&gt;</c> declarations rewritten, which <see cref="ThemeManager.Apply"/> parses (#3577).
///
/// <para>Why regenerate rather than merge an override dictionary: WPF resolves a <c>StaticResource</c> inside a compiled
/// dictionary at load, to the object. Every brush is declared <c>Color="{StaticResource XColor}"</c> and every control style
/// sets brushes with <c>{StaticResource XBrush}</c>, so a later dictionary that redefines the key changes only the
/// <c>DynamicResource</c> consumers and leaves styled controls in the stock palette.</para>
///
/// <para>Mutating the loaded brushes does not work either: values realised from an <c>Application.Resources</c> dictionary
/// are frozen (<c>ResourceDictionary.SealValue</c>), and setting <c>Color</c> throws.</para>
///
/// <para>So the override is applied in the text, before parsing. Each app embeds its theme files a second time as plain text,
/// this class rewrites the overridden <c>&lt;Color x:Key="…"&gt;</c> declarations, and every <c>{StaticResource XColor}</c>
/// resolves against the new value with no color to brush map to maintain. <see cref="BrushDependencies"/> derives the map from
/// the text only so tests can prove the result honours every dependency.</para>
///
/// <para>Cost: one runtime XAML parse of the dictionary per Apply on a theme with overrides.</para>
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
