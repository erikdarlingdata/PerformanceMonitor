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
using System.IO;
using System.Linq;
using System.Text.Json;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The marked logins in force from one session file on (#14086). A login's name can change hands, so an event is mapped by the logins of
/// the file that holds it. <paramref name="FromFile"/> is the number in that file's name, and 0 is every file before the next period.
/// </summary>
public sealed record AgentLoginPeriod(long FromFile, IReadOnlyList<AgentLogin> Logins)
{
    public static string Serialize(IReadOnlyList<AgentLoginPeriod> periods) => JsonSerializer.Serialize(periods);

    /// <summary>The stored periods, oldest first. Empty for a missing or unreadable value.</summary>
    public static IReadOnlyList<AgentLoginPeriod> Parse(string? value)
    {
        try
        {
            return string.IsNullOrEmpty(value) ? [] : JsonSerializer.Deserialize<List<AgentLoginPeriod>>(value) ?? [];
        }
        catch (JsonException)
        {
            return [];
        }
    }

    /// <summary>The number SQL Server ends a session file's name with. It grows with each file. Null when the name has none.</summary>
    public static long? FileNumber(string? path)
    {
        var name = Path.GetFileNameWithoutExtension(path) ?? string.Empty;
        return long.TryParse(name.AsSpan(name.LastIndexOf('_') + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var number) ? number : null;
    }

    /// <summary>True when <paramref name="logins"/> are not the newest period's, so a period that starts at the current file is due.</summary>
    public static bool NeedsPeriod(IReadOnlyList<AgentLoginPeriod> periods, IReadOnlyList<AgentLogin> logins)
    {
        ArgumentNullException.ThrowIfNull(periods);
        return periods.Count == 0 || !periods[^1].Logins.SequenceEqual(logins);
    }

    /// <summary>The periods with <paramref name="logins"/> in force from <paramref name="currentFile"/> on.</summary>
    public static IReadOnlyList<AgentLoginPeriod> With(IReadOnlyList<AgentLoginPeriod> periods, IReadOnlyList<AgentLogin> logins, long? currentFile)
    {
        ArgumentNullException.ThrowIfNull(periods);
        return periods.Count == 0 ? [new(0, logins)]
            : currentFile is not { } file ? periods
            : [.. periods.Where(p => p.FromFile < file), new(file, logins)];
    }

    /// <summary>The periods an unread file can still need, given the file a read reached.</summary>
    public static IReadOnlyList<AgentLoginPeriod> From(IReadOnlyList<AgentLoginPeriod> periods, string file)
    {
        ArgumentNullException.ThrowIfNull(periods);
        var number = FileNumber(file) ?? 0;
        var first = 0;
        for (var i = 1; i < periods.Count && periods[i].FromFile <= number; i++)
        {
            first = i;
        }

        return periods.Skip(first).ToList();
    }

    /// <summary>
    /// The logins to map a file's events with. A name that the file's own period lacks comes from the next period that has it, because the
    /// session can get a name, through another registration, before this one records it.
    /// </summary>
    public static IReadOnlyList<AgentLogin> LoginsFor(IReadOnlyList<AgentLoginPeriod> periods, string file, IReadOnlyList<AgentLogin> current)
    {
        var logins = new List<AgentLogin>();
        foreach (var next in From(periods, file).Select(static p => p.Logins).Append(current))
        {
            logins.AddRange(next.Where(l => !logins.Any(known => string.Equals(known.LoginName, l.LoginName, StringComparison.OrdinalIgnoreCase))).ToList());
        }

        return logins;
    }
}
