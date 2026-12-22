/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The PostgreSQL server log is stamped in a non-UTC zone, so its events cannot be stored (#2993).
/// <see cref="PgLogEntryAssembler"/> is the one throw site, read by <see cref="PgDeadlockLogParser"/> and
/// <see cref="PgLogEventClassifier"/>.
/// <para>The prefix gives only an abbreviation (<c>CST</c> is three zones), so only "is the offset zero" is answerable, and
/// <c>occurred_at</c> is naive UTC. Storing the row would mis-bucket it silently and dropping it would read as no deadlocks,
/// so the runner records a non-fatal degradation status naming <c>log_timezone</c>.</para>
/// </summary>
public sealed class PgLogTimezoneUnsupportedException : Exception
{
    /// <summary>
    /// The setting to change, named in one place so the message and any caller inspecting this cannot
    /// disagree about which GUC is at fault.
    /// </summary>
    public const string SettingName = "log_timezone";

    public PgLogTimezoneUnsupportedException(string? observedZone)
        : base(BuildMessage(observedZone))
        => ObservedZone = observedZone;

    /// <summary>
    /// The zone token the log prefix actually carried, kept alongside the message so a caller can log or
    /// group on it without parsing prose back out.
    /// </summary>
    public string? ObservedZone { get; }

    private static string BuildMessage(string? observedZone)
    {
        var zone = string.IsNullOrWhiteSpace(observedZone) ? "(none)" : observedZone.Trim();

        return "The collector stored nothing from the PostgreSQL server log on this target this cycle, "
            + "and this is NOT an empty log. "
            + $"The log is timestamped '{zone}', which is not a zero-offset zone, so {SettingName} is not "
            + "UTC and every timestamp is local time. "
            + "The collector converts local time only when the target proves it, which needs "
            + $"{SettingName} to be a named zone such as 'Europe/Berlin'. "
            + "A fixed offset such as '-03' is not a named zone, and the abbreviation CST alone names three. "
            + $"Set {SettingName} to a named zone or to 'UTC' on the target, and on managed PostgreSQL "
            + "change it in the parameter group. "
            + "A reload is enough, and the next collection cycle then stores normally.";
    }
}
