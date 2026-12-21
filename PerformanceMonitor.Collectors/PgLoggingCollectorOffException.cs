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
/// The PostgreSQL server's logging collector is off, so there is no server-managed log file for the two
/// log-reading collectors to read (#3410).
///
/// <para>With <c>logging_collector = off</c> the log goes to stderr and whatever started the server captures it,
/// where no SQL function can follow. No grant or path change can produce that file, so this is not a flavour of
/// <c>42501</c> or <c>58P01</c>.</para>
///
/// <para>Zero rows is the healthy resting state of the deadlock read, so a silent zero would read as a server
/// that does not deadlock (#3030). Thrown, the runner records the non-fatal degradation status, never ERROR, so
/// it stays out of collector health and the self-alerts, and the precondition read quotes it back.</para>
///
/// <para>Both collectors' queries gate the directory listing on <c>current_setting('logging_collector')</c> and
/// return a marker row when it is off, which their <c>ReadAsync</c> recognises. Only the <c>pg_read_file</c> route
/// can produce it. The RDS log API has its own ingestors.</para>
/// </summary>
public sealed class PgLoggingCollectorOffException : Exception
{
    /// <summary>
    /// The setting that decides this state, named in one place so the message, the queries' marker and any
    /// caller inspecting this cannot disagree about which GUC is at fault.
    /// </summary>
    public const string SettingName = "logging_collector";

    /// <summary>
    /// The marker the collectors' queries return in place of log rows when the setting is off, and their
    /// <c>ReadAsync</c> recognises. Spliced into both queries from here so the SQL and the C# check share one spelling.
    /// </summary>
    public const string Marker = SettingName + "=off";

    public PgLoggingCollectorOffException()
        : base(BuildMessage())
    {
    }

    private static string BuildMessage() =>
        $"{SettingName} is off on this target, so PostgreSQL writes its log to stderr and whatever started "
        + "the server captures it (systemd's journal, a container runtime, a redirect), where no SQL "
        + "function can follow. There are no server-managed log files to read, so nothing was read this "
        + "cycle, and this is NOT 'the log held nothing'. Neither a grant nor a path change helps: this is "
        + "not 42501's missing privilege and not 58P01's missing file, and anything a leftover log "
        + "directory still holds predates the setting being switched off, which is why it is deliberately "
        + $"not read. To capture deadlocks and plans from this server's log, set {SettingName} = on. It "
        + "is a postmaster setting, so it takes a server RESTART rather than a reload. Recorded as a named "
        + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector "
        + "retries every cycle and starts collecting on the first one after the setting is on.";
}
