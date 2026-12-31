/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Notifications;

/// <summary>Whether a new mute rule repeats one already in force (#4734, #12952).</summary>
public static class MuteRuleDuplicates
{
    public const string Notice = "A mute rule with the same scope, patterns and expiry already exists, so nothing was created.";

    /// <summary>
    /// The rule a new <paramref name="candidate"/> would repeat, or null: enabled, not expired as of <paramref name="nowUtc"/>, and equal
    /// on all seven scope and pattern fields plus the expiry, start, action and schedule. The reason is not part of the identity. With
    /// several matches the oldest answers.
    /// </summary>
    public static MuteRule? Find(IReadOnlyList<MuteRule> rules, MuteRule candidate, DateTime nowUtc) =>
        rules
            .Where(r => r is not null && r.Enabled && !r.IsExpiredAt(nowUtc) && SameScopeAndExpiry(r, candidate))
            .OrderBy(r => r.CreatedAtUtc)
            .FirstOrDefault();

    /// <summary>ORDINAL on the text fields: the spelling a caller sent is the spelling the rule keeps and shows, so a
    /// case-only difference is a different rule, not a repeat. With an id set, the server name is only a label.</summary>
    private static bool SameScopeAndExpiry(MuteRule a, MuteRule b) =>
        a.ServerId == b.ServerId
        && (a.ServerId is not null || string.Equals(a.ServerName, b.ServerName, StringComparison.Ordinal))
        && string.Equals(a.MetricName, b.MetricName, StringComparison.Ordinal)
        && string.Equals(a.ExternalSource, b.ExternalSource, StringComparison.Ordinal)
        && string.Equals(a.DatabasePattern, b.DatabasePattern, StringComparison.Ordinal)
        && string.Equals(a.QueryTextPattern, b.QueryTextPattern, StringComparison.Ordinal)
        && string.Equals(a.WaitTypePattern, b.WaitTypePattern, StringComparison.Ordinal)
        && string.Equals(a.JobNamePattern, b.JobNamePattern, StringComparison.Ordinal)
        && string.Equals(a.ClientAppPattern, b.ClientAppPattern, StringComparison.Ordinal)
        && SameExpiry(a.ExpiresAtUtc, b.ExpiresAtUtc)
        && SameExpiry(a.StartsAtUtc, b.StartsAtUtc)
        && string.Equals(MuteRuleActions.Normalize(a.Action), MuteRuleActions.Normalize(b.Action), StringComparison.Ordinal)
        && a.HasSameSchedule(b);

    /// <summary>Two expiries are the same instant to the store's precision. Postgres keeps microseconds and a .NET
    /// tick is 100 ns, so an expiry sent with seven fractional digits comes back from the store truncated.</summary>
    private static bool SameExpiry(DateTime? a, DateTime? b) =>
        a is null || b is null
            ? a is null && b is null
            : Math.Abs((a.Value - b.Value).Ticks) < TimeSpan.TicksPerMillisecond / 1000;
}
