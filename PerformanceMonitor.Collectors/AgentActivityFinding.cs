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
/// The newest time a run found the agent activity session missing, stopped or changed (#14086). <paramref name="IsStanding"/> is true while
/// the runs cannot repair it.
/// </summary>
public sealed record AgentActivityFinding(DateTime FoundUtc, bool IsStanding, string Text)
{
    private const string TimeFormat = "yyyy-MM-ddTHH:mm:ss.fffZ";

    public override string ToString() =>
        FoundUtc.ToString(TimeFormat, CultureInfo.InvariantCulture) + (IsStanding ? "|standing|" : "|repaired|") + Text;

    public static AgentActivityFinding? Parse(string? value)
    {
        var parts = value?.Split('|', 3);
        return parts is { Length: 3 }
            && DateTime.TryParseExact(parts[0], TimeFormat, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var found)
                ? new AgentActivityFinding(found, parts[1] == "standing", parts[2])
                : null;
    }

    /// <summary>
    /// The finding to store after a run, or null to keep <paramref name="stored"/>. A fault that goes on keeps its first time, and the first
    /// run without a fault marks it repaired, so the same fault is news when it comes back.
    /// </summary>
    public static AgentActivityFinding? After(AgentActivityFinding? stored, string? text, bool isStanding, DateTime nowUtc) =>
        text is null ? (stored is { IsStanding: true } ? stored with { IsStanding = false } : null)
        : isStanding && stored is { IsStanding: true } && stored.Text == text ? null
        : new AgentActivityFinding(nowUtc, isStanding, text);
}
