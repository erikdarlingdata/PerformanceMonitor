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
/// The PostgreSQL target's logging collector is on, but <c>log_destination</c> does not include <c>stderr</c>
/// (#4019), or <c>log_directory</c> holds no stderr-format log file anyway (#3997). Either way the three
/// log-reading collectors have no current file to parse, only <c>csvlog</c> and/or <c>jsonlog</c> output.
///
/// <para>Nothing is broken on a <c>csvlog</c>-only target. Reading a csvlog or jsonlog file as stderr finds
/// nothing and reads as a quiet target (#3030), and a csvlog record containing a bracketed number and a label can
/// match the stderr prefix regex by accident and be stored as an ordinary log line. A csvlog reader is a separate
/// unbuilt feature, so this refuses by name.</para>
///
/// <para>The remedy is a reload: <c>log_destination</c> is <c>sighup</c>, so adding <c>stderr</c> is enough and
/// the existing <c>csvlog</c>/<c>jsonlog</c> output keeps flowing.</para>
///
/// <para>All three collectors' queries open with <see cref="PgServerLogTail.TailCteSql"/> and append
/// <see cref="PgServerLogTail.NoStderrLogFileMarkerSql"/> as a second <c>UNION ALL</c> arm beside
/// <see cref="PgServerLogTail.LoggingCollectorOffMarkerSql"/>, and their <c>ReadAsync</c> throws this on
/// <see cref="Marker"/>. Only the <c>pg_read_file</c> route can produce it. The RDS log API raises its own named
/// failure (<c>RdsLogSource.NewestLogFileAsync</c>).</para>
///
/// <para>The marker fires on the setting, not on an empty directory (#4019). With
/// <c>log_destination = 'csvlog'</c> the syslogger writes one small stderr-format file that <c>newest</c> would
/// find and the collectors would read as quiet. A byte-size rule would misread a quiet stderr target, and a text
/// match goes blind under a translated <c>lc_messages</c>.</para>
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
