/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A value as <c>pg_db_role_setting</c> stores it ("64MB", "5min", "true"), written the way <c>pg_settings.setting</c>
/// reports it: a bare number in the setting's own unit, and on or off (#12642).
/// </summary>
internal static class PgSettingUnits
{
    internal static string ToSettingUnit(string text, string? varType, string? unit)
    {
        var value = text.Trim();
        if (varType == "bool")
        {
            return value.ToLowerInvariant() switch
            {
                "on" or "true" or "tru" or "tr" or "t" or "yes" or "ye" or "y" or "1" => "on",
                "off" or "false" or "fals" or "fal" or "fa" or "f" or "no" or "n" or "of" or "0" => "off",
                _ => value,
            };
        }

        /* pg_settings reports an enum in lower case however it was typed, for every enum a role can set. */
        if (varType == "enum")
        {
            return value.ToLowerInvariant();
        }

        if (varType is not ("integer" or "real") || string.IsNullOrEmpty(unit))
        {
            return value;
        }

        var end = value.Length;
        while (end > 0 && char.IsLetter(value[end - 1]))
        {
            end--;
        }

        /* A number with no suffix is already in the setting's unit. */
        var digits = unit.TrimStart('0', '1', '2', '3', '4', '5', '6', '7', '8', '9');
        var multiplier = unit.Length == digits.Length ? 1d : double.Parse(unit.AsSpan(0, unit.Length - digits.Length), CultureInfo.InvariantCulture);
        if (end == value.Length
            || !double.TryParse(value.AsSpan(0, end), NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            || Scale(value[end..]) is not { } from
            || Scale(digits) is not { } to
            || from.IsTime != to.IsTime)
        {
            return value;
        }

        var converted = number * from.Size / (to.Size * multiplier);
        return (varType == "integer" ? Math.Round(converted) : converted).ToString(CultureInfo.InvariantCulture);
    }

    /* Memory in bytes, time in microseconds: PostgreSQL's own unit names. */
    private static (double Size, bool IsTime)? Scale(string unit) => unit switch
    {
        "B" => (1d, false),
        "kB" => (1024d, false),
        "MB" => (1024d * 1024, false),
        "GB" => (1024d * 1024 * 1024, false),
        "TB" => (1024d * 1024 * 1024 * 1024, false),
        "us" => (1d, true),
        "ms" => (1_000d, true),
        "s" => (1_000_000d, true),
        "min" => (60_000_000d, true),
        "h" => (3_600_000_000d, true),
        "d" => (86_400_000_000d, true),
        _ => null,
    };
}
