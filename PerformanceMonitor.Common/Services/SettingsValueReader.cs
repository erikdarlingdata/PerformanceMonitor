/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.Json;

namespace PerformanceMonitor.Common;

/// <summary>
/// One key whose value was the wrong SHAPE, and what was wrong with it (#2444). Carried rather than thrown,
/// because the whole point is that a bad key costs its own setting and nothing else.
/// </summary>
public readonly record struct SettingsValueProblem(string Key, string Problem)
{
    /// <summary>One line, ready to put in a log or a dialog.</summary>
    public override string ToString() => $"{Key} — {Problem}";
}

/// <summary>
/// Reads typed values out of a parsed settings.json object, recording the keys it could not read
/// instead of throwing on the first one (#2444).
/// Reads check <c>ValueKind</c> first, so a wrong shape (including <c>null</c>) is a recorded problem and
/// the caller keeps its current value.
/// The method is named <c>TryGetProperty</c> because <c>SettingsSampleTests</c> (#2418) regexes
/// <c>TryGetProperty("…"</c> literals out of <c>App.xaml.cs</c> to find the documented keys.
/// </summary>
public sealed class SettingsReader
{
    private readonly JsonElement _root;
    private readonly List<SettingsValueProblem> _problems = new();

    /// <param name="root">The parsed settings.json object. <c>SettingsFileGuard.Read</c> has already decided
    /// that it IS an object, so a document-level fault never reaches here — everything this type reports is a
    /// single value's shape.</param>
    public SettingsReader(JsonElement root) => _root = root;

    /// <summary>Every key whose value could not be read, in the order they were met. Empty is the normal
    /// case and means every key present in the file was applied.</summary>
    public IReadOnlyList<SettingsValueProblem> Problems => _problems;

    /// <summary>
    /// The key's value, or false when the file does not carry that key at all. An absent key is NOT a
    /// problem — it is how every default works and how a settings.json written by an older version behaves.
    /// </summary>
    public bool TryGetProperty(string key, out SettingsValue value)
    {
        if (_root.TryGetProperty(key, out var element))
        {
            value = new SettingsValue(this, key, element);
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>Records one key as unreadable. Idempotent per key so a value read twice cannot report twice.</summary>
    internal void Reject(string key, string problem)
    {
        foreach (var existing in _problems)
        {
            if (string.Equals(existing.Key, key, StringComparison.Ordinal))
            {
                return;
            }
        }

        _problems.Add(new SettingsValueProblem(key, problem));
    }
}

/// <summary>
/// One key's value, which knows its own name so a call site is one line and cannot skip the failure path.
/// The clamps live here and narrow only after clamping: casting an out-of-range Int64 straight to
/// <c>int</c> wraps, so a typed 5000000000 would become a negative threshold.
/// </summary>
public readonly struct SettingsValue
{
    private readonly SettingsReader? _reader;
    private readonly string _key;

    internal SettingsValue(SettingsReader reader, string key, JsonElement element)
    {
        _reader = reader;
        _key = key;
        Element = element;
    }

    /// <summary>The raw element, for the two array-valued settings that enumerate it themselves.</summary>
    public JsonElement Element { get; }

    /// <summary>The value as a bool, or <paramref name="fallback"/> when it is not <c>true</c>/<c>false</c>.</summary>
    public bool Bool(bool fallback) =>
        Element.ValueKind is JsonValueKind.True or JsonValueKind.False
            ? Element.GetBoolean()
            : Reject(fallback, "true or false");

    /// <summary>
    /// The value as an int, unclamped, for settings with no range. A fractional or out-of-range number has
    /// no bound to land on, so it is reported instead. An exact number such as <c>30.0</c> is accepted.
    /// </summary>
    public int WholeNumber(int fallback) =>
        Element.ValueKind != JsonValueKind.Number ? Reject(fallback, "a whole number")
        : Element.TryGetInt32(out var number) ? number
        : Wide(out var wide) && wide == Math.Floor(wide) && wide >= int.MinValue && wide <= int.MaxValue
            ? (int)wide
            : RejectAsUnusableNumber(fallback);

    /// <summary>
    /// The value as an int, clamped into <paramref name="min"/>..<paramref name="max"/>.
    /// <c>TryGetInt64</c> fails for a number beyond Int64 and for <c>30.0</c> or <c>5.5</c>, so the
    /// remainder is read as a double: huge values land on a bound and fractions truncate (#2444).
    /// </summary>
    public int WholeNumber(int fallback, int min, int max) =>
        Element.ValueKind != JsonValueKind.Number ? Reject(fallback, "a whole number")
        : Element.TryGetInt64(out var number) ? (int)Math.Clamp(number, min, max)
        : Wide(out var wide) ? (wide >= max ? max : wide <= min ? min : (int)wide)
        : RejectAsUnusableNumber(fallback);

    /// <summary>The value as a long, clamped into <paramref name="min"/>..<paramref name="max"/>. Same three
    /// cases as <see cref="WholeNumber(int,int,int)"/>, compared rather than clamped because a bound near
    /// <c>long.MaxValue</c> does not survive a round trip through a <see cref="double"/>.</summary>
    public long BigWholeNumber(long fallback, long min, long max) =>
        Element.ValueKind != JsonValueKind.Number ? Reject(fallback, "a whole number")
        : Element.TryGetInt64(out var number) ? Math.Clamp(number, min, max)
        : Wide(out var wide) ? (wide >= max ? max : wide <= min ? min : (long)wide)
        : RejectAsUnusableNumber(fallback);

    /// <summary>The value as a double, clamped into <paramref name="min"/>..<paramref name="max"/>.</summary>
    public double Number(double fallback, double min, double max) =>
        Element.ValueKind != JsonValueKind.Number ? Reject(fallback, "a number")
        : Wide(out var number) ? Math.Clamp(number, min, max)
        : RejectAsUnusableNumber(fallback);

    /// <summary>The number as a finite double, false when it will not be one. Infinity is excluded because a
    /// clamp against it is a comparison that means nothing, and NaN cannot come out of a JSON number at
    /// all — this is the guard, not a claim that either is reachable.</summary>
    private bool Wide(out double value) =>
        Element.TryGetDouble(out value) && double.IsFinite(value);

    /// <summary>The value as a string, or <paramref name="fallback"/> when it is not one.</summary>
    public string Text(string fallback) =>
        Element.ValueKind == JsonValueKind.String
            ? Element.GetString() ?? fallback
            : Reject(fallback, "text");

    /// <summary>
    /// The value as a string, or null when it is not one. A string the caller does not recognise is not
    /// reported here, because the caller validates its own vocabulary.
    /// </summary>
    public string? TextOrNull() =>
        Element.ValueKind == JsonValueKind.String ? Element.GetString() : Reject<string?>(null, "text");

    /// <summary>Whether the value is an array, recording it when it is not.</summary>
    public bool IsArray() =>
        Element.ValueKind == JsonValueKind.Array || Reject(false, "a list");

    /// <summary>
    /// Records a number that cannot be used, naming whether it is fractional or out of range.
    /// The token is truncated because a hand-edited file can hold a thousand-digit number.
    /// </summary>
    private T RejectAsUnusableNumber<T>(T fallback)
    {
        var token = Element.GetRawText();
        var reason = Wide(out var wide) && wide != Math.Floor(wide)
            ? "which is not a whole number"
            : "which is out of range for this setting";

        _reader?.Reject(
            _key,
            string.Format(
                CultureInfo.InvariantCulture,
                "holds {0}, {1}",
                token.Length > 40 ? token[..40] + "…" : token,
                reason));

        return fallback;
    }

    /// <summary>
    /// Records this key against its reader and returns the caller's fallback. The message names the kind
    /// that was found, in the MCP settings loader's phrasing.
    /// </summary>
    private T Reject<T>(T fallback, string expected)
    {
        _reader?.Reject(
            _key,
            string.Format(
                CultureInfo.InvariantCulture,
                "holds a JSON {0} where {1} belongs",
                Element.ValueKind.ToString().ToLowerInvariant(),
                expected));

        return fallback;
    }
}
