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
/// The jsonlog route's "nothing to read yet" state (#4053): <c>logging_collector</c> is on and <c>jsonlog</c> is in
/// <c>log_destination</c>, but no <c>.json</c> file exists yet.
/// <para>Distinct from <see cref="PgNoCsvlogFileException"/> and <see cref="PgNoStderrLogFileException"/>, which name the wrong
/// setting here. <c>PgLogEventsCollector</c>'s jsonlog statement returns <see cref="Marker"/> and its <c>ReadAsync</c> throws
/// this.</para>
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
