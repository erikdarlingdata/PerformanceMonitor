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
/// The jsonlog route's "nothing to read yet" state (#4053): <c>logging_collector</c> is on and
/// <see cref="CollectorContext.PgLogUsesJsonlog"/> found <c>jsonlog</c> in <c>log_destination</c>, but
/// <see cref="PgServerLogTail.TailJsonCteSql"/>'s <c>newest</c> came back empty. No <c>.json</c> file has
/// appeared yet, likely because the target just added <c>jsonlog</c>.
///
/// <para>Not <see cref="PgNoCsvlogFileException"/> or <see cref="PgNoStderrLogFileException"/>, whose messages
/// would name the wrong setting for a target already read through <c>jsonlog</c>. The predicate has the same
/// shape, but the marker literal and exception are distinct so <c>PgLogEventsCollector.ReadAsync</c> cannot
/// confuse the three states.</para>
///
/// <para><c>PgLogEventsCollector</c>'s jsonlog statement appends the marker as a second <c>UNION ALL</c> arm
/// beside <see cref="PgLoggingCollectorOffException.Marker"/>'s, and its <c>ReadAsync</c> throws this on
/// <see cref="Marker"/>.</para>
/// </summary>
public sealed class PgNoJsonlogFileException : Exception
{
    /// <summary>
    /// The marker the jsonlog statement returns when <c>logging_collector</c> is on but no <c>.json</c> file exists
    /// yet, which <c>PgLogEventsCollector.ReadAsync</c> recognises. Distinct from
    /// <see cref="PgNoCsvlogFileException.Marker"/> and <see cref="PgNoStderrLogFileException.Marker"/>.
    /// </summary>
    public const string Marker = "no_jsonlog_file";

    public PgNoJsonlogFileException()
        : base(BuildMessage())
    {
    }

    private static string BuildMessage() =>
        "logging_collector is on and log_destination includes jsonlog on this target, but no .json file has "
        + "appeared under log_directory yet. Most likely jsonlog was only just added to log_destination and "
        + "the syslogger has not rolled a file since the reload. There is no server-managed jsonlog file to "
        + "read, so nothing was read this cycle, and this is NOT 'the log held nothing'. Recorded as a named "
        + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector retries "
        + "every cycle and starts collecting on the first one after a .json file exists.";
}
