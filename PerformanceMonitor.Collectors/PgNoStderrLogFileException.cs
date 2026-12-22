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
/// The logging collector is on but there is no stderr-format log file: <c>log_destination</c> lacks <c>stderr</c> (#4019) or the directory
/// holds none (#3997). Reading csvlog or jsonlog as stderr reads as quiet (#3030) or matches by accident. Adding <c>stderr</c> needs only a
/// reload. Only the <c>pg_read_file</c> route raises this. The marker fires on the setting, as <c>csvlog</c> alone still writes one small
/// stderr
/// file, and a size or message-text test fails on a quiet target or under a translated <c>lc_messages</c>.
/// </summary>
public sealed class PgNoStderrLogFileException : Exception
{
    /// <summary>
    /// The setting whose value decides this state, named in one place so the message, the queries' marker
    /// and any caller inspecting this cannot disagree about which GUC is at fault.
    /// </summary>
    public const string SettingName = "log_destination";

    /// <summary>
    /// The marker the collectors' queries return when <c>logging_collector</c> is on but no stderr-format file
    /// exists, which their <c>ReadAsync</c> recognises. Distinct from <see cref="PgLoggingCollectorOffException.Marker"/>.
    /// </summary>
    public const string Marker = "no_stderr_log_file";

    public PgNoStderrLogFileException()
        : base(BuildMessage())
    {
    }

    private static string BuildMessage() =>
        $"logging_collector is on, but {SettingName} on this target does not include stderr, so there is no "
        + "server-managed stderr-format log file to read for deadlocks or plan captures: only its csvlog "
        + "and/or jsonlog output, if any, which this product does not parse as stderr text (a csvlog row is "
        + "comma-delimited and a jsonlog row opens with '{', so a reader built for the stderr shape would "
        + "either find nothing or, worse, misread a CSV field as a log line). pg_log_events is read from the "
        + $"csvlog file directly when {SettingName} includes csvlog (#4053), so log events keep flowing even "
        + "without stderr. This refusal is deadlocks' and plan captures' only, and this is NOT 'the log held "
        + $"nothing'. To capture deadlocks and plans from this server's log too, add stderr to {SettingName} "
        + "(for example 'stderr,csvlog' to keep csvlog too) and reload the configuration. It is a SIGHUP "
        + "setting, so a reload is enough and this does NOT need a server restart. Recorded as a named "
        + "non-fatal skip rather than an error so it does not fill the log every cycle; the collector retries "
        + $"every cycle and starts collecting on the first one after {SettingName} carries stderr.";
}
