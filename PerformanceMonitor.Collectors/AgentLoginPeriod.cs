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

/// <summary>The number of the file a session writes to, and the server's UTC time (#14086).</summary>
public sealed record AgentSessionPosition(long File, DateTime TimeUtc);

/// <summary>
/// The marked logins in force from one session file on (#14086), because a login's name and mark can change hands. <paramref name="FromFile"/>
/// is the number in the file's name, and 0 is every file before the next period. <paramref name="FromTimeUtc"/> is set when the file also
/// holds events from before the period.
/// </summary>
public sealed record AgentLoginPeriod(long FromFile, IReadOnlyList<AgentLogin> Logins, DateTime? FromTimeUtc = null)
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

    /// <summary>True when <paramref name="logins"/> are not the newest period's, so a new period is due.</summary>
    public static bool NeedsPeriod(IReadOnlyList<AgentLoginPeriod> periods, IReadOnlyList<AgentLogin> logins)
    {
        ArgumentNullException.ThrowIfNull(periods);
        return periods.Count == 0 || !periods[^1].Logins.SequenceEqual(logins);
    }

    /// <summary>
    /// The periods with <paramref name="logins"/> in force from <paramref name="current"/> on. Other names replace the session, which starts
    /// a file. The same names under other marks leave it running, so that period starts at a time inside the file.
    /// </summary>
    public static IReadOnlyList<AgentLoginPeriod> With(IReadOnlyList<AgentLoginPeriod> periods, IReadOnlyList<AgentLogin> logins, AgentSessionPosition? current)
    {
        ArgumentNullException.ThrowIfNull(periods);
        if (periods.Count == 0)
        {
            return [new(0, logins)];
        }

        if (current is not { } position)
        {
            return periods;
        }

        var isSameSession = periods[^1].Logins.Select(static l => l.LoginName).ToHashSet(StringComparer.Ordinal).SetEquals(logins.Select(static l => l.LoginName));
        return isSameSession
            ? [.. periods.Where(p => p.FromFile <= position.File), new(position.File, logins, position.TimeUtc)]
            : [.. periods.Where(p => p.FromFile < position.File), new(position.File, logins)];
    }

    /// <summary>
    /// The periods the unread events can still need, given the file a read reached and the other files it passed. A buffered event from before
    /// a timed period can be in the file after the period's own (#14086), so the earlier period stays until that file is read to its end.
    /// </summary>
    public static IReadOnlyList<AgentLoginPeriod> From(IReadOnlyList<AgentLoginPeriod> periods, string file, IEnumerable<string> passed)
    {
        ArgumentNullException.ThrowIfNull(periods);
        var number = FileNumber(file) ?? 0;
        var finished = passed.Select(static f => FileNumber(f) ?? 0).Where(f => f < number).DefaultIfEmpty(0).Max();
        var first = periods.Count - 1;
        while (first > 0 && (periods[first].FromTimeUtc is null ? periods[first].FromFile > number : periods[first].FromFile >= finished))
        {
            first--;
        }

        return periods.Skip(Math.Max(first, 0)).ToList();
    }

    /// <summary>The index of the period an event belongs to. An event can reach a later file than the one its period ended in.</summary>
    public static int IndexFor(IReadOnlyList<AgentLoginPeriod> periods, string file, DateTime eventTimeUtc)
    {
        ArgumentNullException.ThrowIfNull(periods);
        var number = FileNumber(file) ?? 0;
        var index = periods.Count - 1;
        while (index > 0 && (periods[index].FromFile > number || periods[index].FromTimeUtc > eventTimeUtc))
        {
            index--;
        }

        return Math.Max(index, 0);
    }

    /// <summary>
    /// The logins to map a file's events of one period with. A name that the period lacks comes from the next period that has it, because the
    /// session can get a name, through another registration, before this one records it. For the same reason a login another registration
    /// stores is this one's when a later period of the file says so, and a row that both read is stored once.
    /// </summary>
    public static IReadOnlyList<AgentLogin> LoginsFor(IReadOnlyList<AgentLoginPeriod> periods, int index, string file, IReadOnlyList<AgentLogin> current)
    {
        var number = FileNumber(file) ?? 0;
        var unread = periods.Skip(index).ToList();
        var own = unread.Where(p => p.FromFile <= number).SelectMany(static p => p.Logins).Where(static l => !l.StoredElsewhere).ToList();
        var logins = new List<AgentLogin>();
        foreach (var next in unread.Select(static p => p.Logins).Append(current))
        {
            logins.AddRange(next
                .Where(l => !logins.Any(known => string.Equals(known.LoginName, l.LoginName, StringComparison.OrdinalIgnoreCase)))
                .Select(l => l.StoredElsewhere ? own.Find(o => o.LoginName == l.LoginName) ?? l : l)
                .ToList());
        }

        return logins;
    }
}
