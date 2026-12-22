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
/// #4053: <c>logging_collector</c> is on and <c>log_destination</c> has <c>csvlog</c>, but <see cref="PgServerLogTail.TailCsvCteSql"/>
/// found
/// no <c>.csv</c> file yet, likely because <c>csvlog</c> was just added.
/// <para>Distinct from <see cref="PgNoStderrLogFileException"/>, whose message would tell the operator to add <c>stderr</c> to a target
/// read
/// through <c>csvlog</c>. <c>PgLogEventsCollector</c>'s csvlog statement returns the marker in a <c>UNION ALL</c> arm beside
/// <see cref="PgLoggingCollectorOffException.Marker"/>'s, and its <c>ReadAsync</c> throws this on <see cref="Marker"/>.</para>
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
