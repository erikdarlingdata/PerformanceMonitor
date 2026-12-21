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
/// The csvlog route's "nothing to read yet" state (#4053): <c>logging_collector</c> is on and
/// <see cref="CollectorContext.PgLogUsesCsvlog"/> found <c>csvlog</c> in <c>log_destination</c>, but
/// <see cref="PgServerLogTail.TailCsvCteSql"/>'s <c>newest</c> came back empty. No <c>.csv</c> file has appeared
/// yet, likely because the target just added <c>csvlog</c>.
///
/// <para>Not <see cref="PgNoStderrLogFileException"/>, whose message would tell an operator to add <c>stderr</c>
/// to a target already read through <c>csvlog</c>. The predicate has the same shape, but the marker literal and
/// exception are distinct so <c>PgLogEventsCollector.ReadAsync</c> cannot confuse the two states.</para>
///
/// <para><c>PgLogEventsCollector</c>'s csvlog statement appends the marker as a second <c>UNION ALL</c> arm
/// beside <see cref="PgLoggingCollectorOffException.Marker"/>'s, and its <c>ReadAsync</c> throws this on
/// <see cref="Marker"/>.</para>
/// </summary>
public sealed class PgNoCsvlogFileException : Exception
{
    /// <summary>
    /// The marker the csvlog statement returns when <c>logging_collector</c> is on but no <c>.csv</c> file exists
    /// yet, which <c>PgLogEventsCollector.ReadAsync</c> recognises. Distinct from
    /// <see cref="PgNoStderrLogFileException.Marker"/>.
    /// </summary>
    public const string Marker = "no_csvlog_file";

    public PgNoCsvlogFileException()
        : base(BuildMessage())
    {
    }

    private static string BuildMessage() =>
        "logging_collector is on and log_destination includes csvlog on this target, but no .csv file has "
        + "appeared under log_directory yet. Most likely csvlog was only just added to log_destination and "
        + "the syslogger has not rolled a file since the reload. There is no server-managed csvlog file to "
        + "read, so nothing was read this cycle, and this is NOT 'the log held nothing'. Recorded as a named "
        + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector retries "
        + "every cycle and starts collecting on the first one after a .csv file exists.";
}
