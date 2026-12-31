/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using PerformanceMonitor.Common;
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The "precondition" answer (#2546): a read is empty because a runtime precondition on the monitored server is unmet
/// (session stopped, missing extension, denied grant, Query Store off). Unlike engine gaps it can be fixed, so it is
/// answered at read time from <c>collection_log</c> and <c>query_store_health</c>, not by an <c>AppliesTo</c> gate.
/// Remedy text is the server's own stored error. Call order: capability, precondition, then the read's own miss,
/// all after the read, so rows that exist are still returned (#2511).
/// </summary>
public static class CollectorRuntimePrecondition
{
    /// <summary>
    /// The miss word. Not <c>empty</c>, <c>unavailable</c> or <c>not_collected</c>: the collector runs and this is fixable.
    /// </summary>
    public const string StatusWord = "precondition";

    /// <summary>
    /// collection_log status meaning the collector's Extended Events session is absent or stopped.
    /// <para>Baked into <c>collect.collection_health_hourly</c> through <see cref="NamedSkipStatusSqlList"/>: changing it
    /// needs the aggregate dropped and rebuilt (#3893, #3698).</para>
    /// </summary>
    public const string CaptureSessionMissingStatus = "SESSION_MISSING";

    /// <summary>
    /// collection_log status for every non-fatal degradation (grant, missing object, platform feature). The stored
    /// error explains it. A missing declared extension has <see cref="ExtensionMissingStatus"/> instead (#3240).
    /// <para>Baked into <c>collect.collection_health_hourly</c>, as with <see cref="CaptureSessionMissingStatus"/> (#3893).</para>
    /// </summary>
    public const string DegradedStatus = "PERMISSIONS";

    /// <summary>
    /// collection_log status meaning a declared PostgreSQL extension is not installed (#3240), or is created while its library is not
    /// loaded (<see cref="IsLibraryNotLoaded"/>). Performance Insights off and auto_explain not loaded are stored under it too (#13734). No grant helps, so it is split from <see cref="DegradedStatus"/> and its pg_monitor hint.
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it needs the aggregate rebuilt (#3893).</para>
    /// </summary>
    public const string ExtensionMissingStatus = "EXTENSION_MISSING";

    /// <summary>#13230: how the stored text of an <see cref="ExtensionMissingStatus"/> run names an extension that is created but not loaded.</summary>
    public const string LibraryNotLoadedText = " is created, but its library is not loaded at server start";

    /// <summary>#13230: whether a stored text, or a message that quotes it, is about an extension that is created but not loaded.</summary>
    public static bool IsLibraryNotLoaded(string? text) => text?.Contains(LibraryNotLoadedText, StringComparison.Ordinal) == true;

    /// <summary>#13734: how the stored text of an <see cref="ExtensionMissingStatus"/> run opens when Performance Insights is off on the instance.</summary>
    public const string PerformanceInsightsOffText = "Performance Insights is off on this instance";

    /// <summary>#13734: how the stored text of an <see cref="ExtensionMissingStatus"/> run opens when <c>auto_explain</c>, a library without an extension, is not loaded.</summary>
    public const string AutoExplainNotLoadedText = "auto_explain is not loaded on this target";

    /// <summary>#13734: whether a stored text, or a message that quotes it, says that Performance Insights is off.</summary>
    public static bool IsPerformanceInsightsOff(string? text) => text?.Contains(PerformanceInsightsOffText, StringComparison.Ordinal) == true;

    /// <summary>#13734: whether a stored text, or a message that quotes it, says that <c>auto_explain</c> is not loaded.</summary>
    public static bool IsAutoExplainNotLoaded(string? text) => text?.Contains(AutoExplainNotLoadedText, StringComparison.Ordinal) == true;

    /// <summary>
    /// Statuses meaning the run stood down because a runtime precondition was unmet. Built from the constants so a
    /// rename moves it. ERROR, YIELDED and ABANDONED are out: the operator cannot fix them on the monitored server.
    /// </summary>
    public static readonly IReadOnlySet<string> NamedSkipStatuses =
        new HashSet<string>(StringComparer.Ordinal)
        {
            ExtensionMissingStatus,
            DegradedStatus,
            CaptureSessionMissingStatus,
        };

    /// <summary>
    /// <see cref="NamedSkipStatuses"/> as a SQL <c>IN</c> list, a <c>const</c> because its consumers are const
    /// interpolated strings (#3819).
    /// <para>Baked into <c>collect.collection_health_hourly</c>: changing it or adding a status needs the aggregate
    /// rebuilt (#3893).</para>
    /// </summary>
    public const string NamedSkipStatusSqlList =
        "'" + ExtensionMissingStatus + "', '" + DegradedStatus + "', '" + CaptureSessionMissingStatus + "'";

    /// <summary>
    /// True when <paramref name="status"/> is one of <see cref="NamedSkipStatuses"/>. A null or unknown status answers false:
    /// absence is not a claim that a run stood down, and an unknown status is not one this build may call benign.
    /// </summary>
    public static bool IsNamedSkip(string? status) =>
        status is not null && NamedSkipStatuses.Contains(status);

    /// <summary>
    /// Hours without any run, against the server's latest collection, before <see cref="GatedOffMessage"/> calls a gate
    /// off. Must equal <c>CollectorHealthClassifier.FailingThresholdHours</c> (this assembly references nothing).
    /// </summary>
    public const double GoneDarkHours = 24.0;

    /// <summary>
    /// Minutes of slack on top of a collector's default cadence before any surface may say it never ran. A collector is not due
    /// until the server's first collection plus its cadence plus this slack (see <see cref="IsInsideFirstRunGrace"/>).
    /// </summary>
    public const int FirstRunSlackMinutes = 10;

    /// <summary>
    /// What could stop the running_jobs collector, as <c>get_running_jobs</c> words it on both SKUs. One copy, so the two tools
    /// cannot drift. Each cause is named as possible, because the gated-off arm cannot see which applies.
    /// </summary>
    public const string RunningJobsPossibleCauses =
        "Possible cause: this is an AWS RDS instance, where the Agent job tables are not reachable to a " +
        "monitoring login and no grant changes that. A login without msdb access does not stop this " +
        "collector: it runs and reports a permission error instead, and a grant takes effect on its next run.";

    /// <summary>
    /// Possible causes for agent_alerts, as <c>get_agent_alerts</c> words them (#6874). Azure SQL Database and Managed
    /// Instance answer <c>not_collected</c> first, leaving AWS RDS, which reports an ordinary edition.
    /// </summary>
    public const string AgentAlertsPossibleCauses =
        "Possible cause: this is an AWS RDS instance, where this collector does not run. A login without msdb access " +
        "does not stop this collector: it runs and reports a permission error instead, and a grant takes effect on its next run.";

    /// <summary>
    /// The closing sentence every precondition message ends on. One copy, like
    /// <c>CollectorEngineCapability.PermanentGapEpilogue</c>, so the messages agree about what a precondition is.
    /// </summary>
    private const string PreconditionEpilogue =
        "This is a runtime PRECONDITION, not a permanent engine capability gap and not a collection outage: " +
        "it can be satisfied on the monitored server, and this read re-derives it on EVERY call rather than " +
        "deciding it once at connect time, so the first collection cycle after it is satisfied is the one " +
        "this read starts answering from, with nothing to restart on the monitoring side.";

    /// <summary>
    /// Epilogue for a precondition whose fact is read once at connect and cached, where
    /// <see cref="PreconditionEpilogue"/>'s "nothing to restart" is false. <c>SESSION_MISSING</c> uses the latter,
    /// since the app recreates the session.
    /// </summary>
    private const string ConnectScopedEpilogue =
        "This is a runtime PRECONDITION, not a permanent engine capability gap and not a collection outage: " +
        "it can be satisfied on the monitored server. But unlike most preconditions this one is NOT " +
        "re-derived every cycle: it is read once when the service connects to this server and cached for " +
        "that connection's life, so satisfying it is not enough on its own: the service has to reconnect " +
        "(restart it, or change this server's configuration, which drops the cached connection) before " +
        "collection resumes. Retrying this read before that will return exactly this answer again.";

    /// <summary>
    /// The precondition explanation from the collector's latest run, or null. Only the latest run counts, since a
    /// precondition is current state. SUCCESS, ERROR and YIELDED answer null.
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read that missed.</param>
    /// <param name="status">The <c>collection_log</c> status of that collector's most recent run.</param>
    /// <param name="errorMessage">That run's stored explanation, the sentence the runner already wrote.</param>
    /// <param name="observedUtc">When that run happened, so the reader can judge how current this is.</param>
    /// <param name="isCloudSql">The server is Google Cloud SQL, where no msdb right can be granted (#13192).</param>
    /// <param name="pastRange">The run is the newest inside a range that ended in the past (#13447), so nothing is said about today.</param>
    public static string? CollectionOutcomeMessage(
        string serverName,
        string collectorName,
        string? status,
        string? errorMessage,
        DateTime? observedUtc,
        bool isCloudSql = false,
        bool pastRange = false) =>
        pastRange
            ? PastRangeOutcome(serverName, collectorName, status, errorMessage, observedUtc)
            : BuildCollectionOutcome(serverName, collectorName, status, errorMessage, observedUtc, forReader: false, isCloudSql);

    /// <summary>What stopped a collector in a range that ended in the past, for every surface. No remedy and no epilogue: a later cycle
    /// cannot change the answer, and the cause can be gone (#13447).</summary>
    private static string? PastRangeOutcome(string serverName, string collectorName, string? status, string? errorMessage, DateTime? observedUtc)
    {
        bool Is(string word) => string.Equals(status, word, StringComparison.OrdinalIgnoreCase);

        /* The run read nothing, but the runs before it can have, so only the end of the range is claimed. */
        if (Is(CollectorSuccessStatus) && PerformanceMonitor.Common.DefaultTraceOffNote.TryParse(errorMessage))
        {
            return $"The default trace of {serverName} was off at the end of this range: the {collectorName} collector's newest run " +
                   $"in it{DescribeObserved(observedUtc)} found no default trace to read.";
        }

        var cause = Is(CaptureSessionMissingStatus) ? $"{serverName} did not have the Extended Events session the {collectorName} collector reads"
            : Is(ExtensionMissingStatus) && IsLibraryNotLoaded(errorMessage)
                ? $"the library of the PostgreSQL extension the {collectorName} collector reads was not loaded on {serverName}"
            : Is(ExtensionMissingStatus) && IsPerformanceInsightsOff(errorMessage)
                ? $"Performance Insights, which the {collectorName} collector reads, was off on {serverName}"
            : Is(ExtensionMissingStatus) && IsAutoExplainNotLoaded(errorMessage)
                ? $"the auto_explain library, which the {collectorName} collector needs, was not loaded on {serverName}"
            : Is(ExtensionMissingStatus) ? $"the PostgreSQL extension the {collectorName} collector reads was not installed on {serverName}"
            : Is(DegradedStatus) ? $"the {collectorName} collector could not read its source on {serverName}"
            : null;
        if (cause is null)
        {
            return null;
        }

        var said = string.IsNullOrWhiteSpace(errorMessage) ? "" : $" The server said then: {errorMessage.Trim()}";
        return $"In this range {cause}. The collector's newest run in the range{DescribeObserved(observedUtc)} recorded that.{said}";
    }

    /// <summary>
    /// Closing sentence of the DEGRADED answer for MCP clients only (#6869). The reader variant and
    /// <c>runtimePreconditionText</c> in plain-text.js leave it out.
    /// </summary>
    public const string DegradedClientSentence =
        "Act on that sentence: it is what the monitored server itself answered, and it distinguishes the states this " +
        "one status carries: a grant the login was refused, a source object that does not exist " +
        "on this target, and a feature the platform does not implement or has switched off.";

    private static string? BuildCollectionOutcome(
        string serverName,
        string collectorName,
        string? status,
        string? errorMessage,
        DateTime? observedUtc,
        bool forReader,
        bool isCloudSql)
    {
        if (string.IsNullOrWhiteSpace(status))
        {
            return null;
        }

        var observed = DescribeObserved(observedUtc);
        var said = DescribeServerAnswer(errorMessage);

        /* #9107: the default trace is turned off on the server. The run is a SUCCESS that carries the count, so this arm reads the note,
           not the status. Not a grant: nothing about the monitoring login changes it, and the statement that does is named here. */
        if (string.Equals(status, CollectorSuccessStatus, StringComparison.OrdinalIgnoreCase)
            && PerformanceMonitor.Common.DefaultTraceOffNote.TryParse(errorMessage))
        {
            return $"The {collectorName} collector is running against {serverName}, but the server's default trace is turned off " +
                   $"('{PerformanceMonitor.Common.DefaultTraceOffNote.SettingName}' is 0 in sys.configurations): its last run{observed} found no " +
                   $"default trace to read, so no default trace events are being stored. This is a setup step on the monitored server, not a " +
                   $"permission problem and not a monitoring fault. To turn the default trace on, run: " +
                   $"{PerformanceMonitor.Common.DefaultTraceOffNote.EnableStatement} " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, CaptureSessionMissingStatus, StringComparison.OrdinalIgnoreCase))
        {
            return $"{serverName} does not currently have the Extended Events session the {collectorName} " +
                   $"collector reads: its last run{observed} recorded {CaptureSessionMissingStatus}, so " +
                   $"{CapturePathOf(collectorName)} is not being captured at all.{said} The app creates " +
                   "its capture sessions when it connects to a server and ensures them again at least once an hour, " +
                   "so it creates a missing session and starts a stopped one within the hour, if the " +
                   "session is still missing after that, check that the monitoring login holds " +
                   "ALTER ANY EVENT SESSION, because the create needs it. " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase) && IsLibraryNotLoaded(errorMessage))
        {
            return $"The {collectorName} collector is running against {serverName}, but the library of the PostgreSQL extension it reads " +
                   $"is not loaded there: its last run{observed} was recorded as a named non-fatal skip, so nothing from " +
                   $"{CapturePathOf(collectorName)} is being stored.{said} " +
                   "Loading the library at server start is the remedy, which takes a restart. No grant will change this. " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase) && IsPerformanceInsightsOff(errorMessage))
        {
            return $"The {collectorName} collector is running against {serverName}, but Performance Insights, which it reads, " +
                   $"is off there: its last run{observed} was recorded as a named non-fatal skip, so nothing from " +
                   $"{CapturePathOf(collectorName)} is being stored.{said} " +
                   "Turning Performance Insights on for the instance is the remedy. Leaving it off is also a legitimate choice. " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase) && IsAutoExplainNotLoaded(errorMessage))
        {
            return $"The {collectorName} collector is running against {serverName}, but the auto_explain library is not loaded there: " +
                   $"its last run{observed} was recorded as a named non-fatal skip, so nothing from " +
                   $"{CapturePathOf(collectorName)} is being stored.{said} " +
                   "The remedy has two steps: add auto_explain to shared_preload_libraries, which takes a restart, and set auto_explain.log_min_duration " +
                   "to a threshold in milliseconds, not to 0, which logs every statement. At its default of -1 no plan is logged. The library has no CREATE EXTENSION step, " +
                   "and no grant will change this. " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase))
        {
            return $"The {collectorName} collector is running against {serverName} but the PostgreSQL " +
                   $"extension it reads is not installed there: its last run{observed} was recorded as a " +
                   $"named non-fatal skip, so nothing from {CapturePathOf(collectorName)} is being stored.{said} " +
                   "The stored sentence names the extension and the database to create it in. Installing " +
                   "it is the remedy, and no grant will change this. An optional extension left " +
                   "uninstalled is also a legitimate resting state; the skip simply keeps that choice " +
                   "visible. " +
                   PreconditionEpilogue;
        }

        if (string.Equals(status, DegradedStatus, StringComparison.OrdinalIgnoreCase))
        {
            return $"The {collectorName} collector is running against {serverName} but cannot read its " +
                   $"source: its last run{observed} was recorded as a non-fatal skip rather than a failure, " +
                   $"so nothing from {CapturePathOf(collectorName)} is being stored.{said} " +
                   MsdbGrantSentence(collectorName, isCloudSql) +
                   (forReader ? "" : DegradedClientSentence + " ") +
                   PreconditionEpilogue;
        }

        return null;
    }

    /// <summary>
    /// <see cref="CollectionOutcomeMessage"/> for a person (#6861, #6764): no PRECONDITION epilogue and no
    /// <see cref="DegradedClientSentence"/> (#6869). plain-text.js cuts the MCP answer the same way.
    /// </summary>
    public static string? CollectionOutcomeReaderMessage(
        string serverName,
        string collectorName,
        string? status,
        string? errorMessage,
        DateTime? observedUtc,
        bool isCloudSql = false,
        bool pastRange = false)
    {
        if (pastRange)
        {
            return PastRangeOutcome(serverName, collectorName, status, errorMessage, observedUtc);
        }

        var message = BuildCollectionOutcome(serverName, collectorName, status, errorMessage, observedUtc, forReader: true, isCloudSql);

        return message is not null && message.EndsWith(PreconditionEpilogue, StringComparison.Ordinal)
            ? message[..^PreconditionEpilogue.Length].TrimEnd()
            : message;
    }

    /// <summary>
    /// The explanation when a collector is not being invoked on a server that is collecting, else null (see
    /// <see cref="ClassifyGatedOff"/>). An off <c>AppliesTo</c> gate writes no row, so the read would claim
    /// <c>empty</c>. Uses recency, not existence, since a store can hold SUCCESS rows for gated
    /// cycles (#2580). Measured against the server's last collection, so a stopped service is not read as gates off.
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read that missed.</param>
    /// <param name="gateCandidates">Operator-facing description of what could switch this collector off.</param>
    /// <param name="collectorLastRunUtc">This collector's most recent run of any status against this server, or null when none.</param>
    /// <param name="serverLastCollectedUtc">The server's most recent run by any collector, or null if none.</param>
    /// <param name="serverFirstCollectedUtc">The server's oldest run by any collector, or null when none, which makes no
    /// first-run grace claim. No default, so a caller cannot drop the grace by omission.</param>
    /// <param name="serviceStartedUtc">When the collecting service process started, or null if unknown (#6932).
    /// See <see cref="IsInsideFirstRunGrace"/>.</param>
    public static string? GatedOffMessage(
        string serverName,
        string collectorName,
        string gateCandidates,
        DateTime? collectorLastRunUtc,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc = null)
    {
        switch (ClassifyGatedOff(collectorName, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc))
        {
            case GatedOffCase.GoneDark:
                /* Both instants, because this is a claim about NOW assembled from two stored measurements and the
                   reader is the only one who can judge the pair. Saying "never run" here would also be false, and
                   falsifiable by the run log the same reader can query. */
                return $"The {collectorName} collector is no longer being invoked against {serverName}: its last " +
                       $"run of any kind{DescribeObserved(collectorLastRunUtc)} predates the server's own newest " +
                       $"collection{DescribeObserved(serverLastCollectedUtc)} by more than " +
                       $"{GoneDarkHours.ToString("0", CultureInfo.InvariantCulture)} hours. That combination " +
                       $"usually means the collector is switched off for this server rather than that it has " +
                       $"nothing to report. If it is switched off, this read cannot tell you the state it " +
                       $"describes, only that it is no longer permitted to look. {gateCandidates} " +
                       ConnectScopedEpilogue;

            case GatedOffCase.NotYetDue:
                return NotYetRunMessage(serverName, collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc);

            case GatedOffCase.NeverRan:
                return $"The {collectorName} collector has never run against {serverName}, while the server itself " +
                       $"is collecting normally{DescribeObserved(serverLastCollectedUtc)}. That combination usually " +
                       $"means the collector is switched off for this server rather than that it has nothing to " +
                       $"report. If it is switched off, this read cannot tell you the state it describes, only " +
                       $"that it was never permitted to look. {gateCandidates} " +
                       ConnectScopedEpilogue;

            default:
                return null;
        }
    }

    /// <summary>
    /// <see cref="GatedOffMessage"/> worded for a desktop panel or web reader (#6764). The words must match
    /// <c>runtimePreconditionText</c> in plain-text.js (#6760). Null where <see cref="GatedOffMessage"/> is null.
    /// </summary>
    public static string? GatedOffReaderMessage(
        string serverName,
        string collectorName,
        string gateCandidates,
        DateTime? collectorLastRunUtc,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc = null)
    {
        var causes = gateCandidates.Trim();
        var tail = (causes.Length == 0 ? "" : " " + causes) + ReconnectStep;
        switch (ClassifyGatedOff(collectorName, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc))
        {
            case GatedOffCase.GoneDark:
                return $"The {CollectorWords(collectorName)} collector has not run for this server for over " +
                       $"{GoneDarkHours.ToString("0", CultureInfo.InvariantCulture)} hours, so there is nothing current to show." +
                       tail;

            case GatedOffCase.NeverRan:
                return $"The {CollectorWords(collectorName)} collector has never run for this server, so there is nothing to show." +
                       tail;

            default:
                return GatedOffMessage(
                    serverName, collectorName, gateCandidates, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc);
        }
    }

    /// <summary>What <see cref="ConnectScopedEpilogue"/> tells a reader to do, in the words the web page uses.</summary>
    private const string ReconnectStep =
        " After you fix the cause, the service must reconnect to this server before collection starts again. " +
        "Restart the service, or change this server's settings.";

    /// <summary>A collector's name the way a panel says it: <c>running_jobs</c> is "Running Jobs".</summary>
    private static string CollectorWords(string collectorName) =>
        string.Join(
            " ",
            collectorName.Split('_').Select(w => w.Length == 0 ? w : char.ToUpperInvariant(w[0]) + w[1..]));

    /// <summary>The reason word of an <see cref="ExtensionMissingStatus"/> run, told apart by its stored text (#13734).</summary>
    private static string ExtensionMissingReason(string? message) =>
        IsLibraryNotLoaded(message) ? "extension_not_loaded"
        : IsPerformanceInsightsOff(message) ? "performance_insights_off"
        : IsAutoExplainNotLoaded(message) ? "auto_explain_not_loaded"
        : "extension_missing";

    /// <summary>
    /// Structured fields the web page builds its sentence from, so it never parses the tool's message (#7410).
    /// Null for any other status. Lite and Darling both call it. <paramref name="message"/> is the answer that quotes the run's stored text.
    /// </summary>
    /// <remarks><paramref name="pastRange"/> adds <c>past_range</c>, and the page then words the reason in the past (#13447).</remarks>
    public static object? StructuredReason(string collectorName, string? status, string? message = null, bool pastRange = false)
    {
        if (pastRange)
        {
            var reason = string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase)
                    ? ExtensionMissingReason(message)
                : string.Equals(status, DegradedStatus, StringComparison.OrdinalIgnoreCase) ? "source_unreadable"
                : string.Equals(status, CaptureSessionMissingStatus, StringComparison.OrdinalIgnoreCase) ? "capture_session_missing"
                : null;
            return reason is null ? null : new { reason, collector = collectorName, past_range = true };
        }

        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase))
        {
            var required = CollectorCatalog.Find(collectorName)?.RequiredPgExtensions ?? Array.Empty<PgExtensionDependency>();
            return new
            {
                reason = ExtensionMissingReason(message),
                collector = collectorName,
                extensions = required.Select(r => r.ExtensionName).ToArray(),
                restart_required = IsAutoExplainNotLoaded(message) || required.Any(r => r.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries),
            };
        }

        if (string.Equals(status, DegradedStatus, StringComparison.OrdinalIgnoreCase))
        {
            return new { reason = "source_unreadable", collector = collectorName };
        }

        if (string.Equals(status, CaptureSessionMissingStatus, StringComparison.OrdinalIgnoreCase))
        {
            return new { reason = "capture_session_missing", collector = collectorName };
        }

        return null;
    }

    /// <summary>
    /// The <c>empty</c> sentence for a healthy collector with no stored rows, else null (#6453): latest run SUCCESS with
    /// no note or a measurements-only note (#6903). Ring-buffer truncation notes do not count, the read was blind.
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read.</param>
    /// <param name="what">What the read found none of, as a plural noun phrase.</param>
    /// <param name="status">The <c>collection_log</c> status of that collector's most recent run.</param>
    /// <param name="errorMessage">That run's stored note, if any.</param>
    /// <param name="observedUtc">When that run happened.</param>
    /// <param name="watched">The verdict on the range the read asked for (#12948), or null for a read with no range. One clean run is
    /// no all-clear for a range that was not watched to its ends.</param>
    /// <param name="quoteRun">False for a past range that the run given here is outside of: its time is then left out (#13447).</param>
    public static string? HealthyEmptyMessage(
        string serverName,
        string collectorName,
        string what,
        string? status,
        string? errorMessage,
        DateTime? observedUtc,
        WatchVerdict? watched = null,
        bool quoteRun = true)
    {
        if (observedUtc is not DateTime at
            || !string.Equals(status, "SUCCESS", StringComparison.OrdinalIgnoreCase)
            || (!string.IsNullOrWhiteSpace(errorMessage) && !CollectorMeasurementNote.IsMeasurementsOnly(errorMessage)))
        {
            return null;
        }

        if (!quoteRun)
        {
            return watched is { IsAllClear: false }
                ? string.Format(CultureInfo.InvariantCulture, "No {0} are stored for {1}. {2}", what, serverName, watched.Sentence)
                : string.Format(
                    CultureInfo.InvariantCulture,
                    "No {0} are stored for {1}, and that is a true negative rather than missing data: the {2} collector watched this range. "
                    + "get_collection_health shows the run history.",
                    what, serverName, collectorName);
        }

        if (watched is { IsAllClear: false })
        {
            return string.Format(
                CultureInfo.InvariantCulture,
                "No {0} are stored for {1}. The {2} collector's newest run ({3:yyyy-MM-dd HH:mm:ss} UTC) completed and found none. {4}",
                what, serverName, collectorName, at, watched.Sentence);
        }

        return string.Format(
            CultureInfo.InvariantCulture,
            "No {0} are stored for {1}, and that is a true negative rather than missing data: the {2} collector's newest run "
            + "({3:yyyy-MM-dd HH:mm:ss} UTC) completed without a fault and its source returned no rows. "
            + "get_collection_health shows the run history.",
            what, serverName, collectorName, at);
    }

    /// <summary>
    /// The status word for the sentence <see cref="GatedOffMessage"/> gives inside a collector's first-run grace. Nothing is
    /// in the way of a collector that is not due yet: this server could have the data and does not have it right now.
    /// </summary>
    public const string NotYetDueStatusWord = "unavailable";

    /// <summary>
    /// The status word for what <see cref="GatedOffMessage"/> says from the same facts: <see cref="NotYetDueStatusWord"/> inside
    /// the first-run grace, and <see cref="StatusWord"/> for both switched-off notes.
    /// </summary>
    public static string GatedOffStatusWord(
        string collectorName,
        DateTime? collectorLastRunUtc,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc = null) =>
        ClassifyGatedOff(collectorName, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc)
            == GatedOffCase.NotYetDue
            ? NotYetDueStatusWord
            : StatusWord;

    /// <summary>
    /// The first-run grace, shared by every surface: first collection plus default cadence plus
    /// <see cref="FirstRunSlackMinutes"/>. On-start collectors have cadence 0, not
    /// <see cref="CollectorScheduleDefaults.OnLoadRecaptureMinutes"/>. False for no default schedule or off by default.
    /// </summary>
    public static bool IsInsideFirstRunGrace(
        string collectorName, DateTime? serverLastCollectedUtc, DateTime? serverFirstCollectedUtc, DateTime? serviceStartedUtc = null)
    {
        return InsideGrace(collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc, out _);
    }

    /// <summary>
    /// <paramref name="fromServiceStart"/> is true when only the service start puts the collector inside the grace, as for
    /// a collector an upgrade adds (#6932). Never for cadence 0 collectors.
    /// </summary>
    private static bool InsideGrace(
        string collectorName,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc,
        out bool fromServiceStart)
    {
        fromServiceStart = false;
        if (serverLastCollectedUtc is not { } lastCollected
            || !CollectorScheduleDefaults.All.TryGetValue(collectorName, out var schedule)
            || !schedule.DefaultEnabled
            || schedule.FrequencyMinutes < 0)
        {
            return false;
        }

        if (serverFirstCollectedUtc is { } firstCollected
            && lastCollected < firstCollected.AddMinutes(schedule.FrequencyMinutes + FirstRunSlackMinutes))
        {
            return true;
        }

        fromServiceStart = schedule.FrequencyMinutes > 0
                           && serviceStartedUtc is { } started
                           && lastCollected < started.AddMinutes(schedule.FrequencyMinutes + FirstRunSlackMinutes);
        return fromServiceStart;
    }

    /// <summary>
    /// The sentence for a collector with no run yet inside its grace (<see cref="IsInsideFirstRunGrace"/>), else null.
    /// It names both collections so a stopped server reads as stopped. Times are UTC, marked "Z".
    /// </summary>
    public static string? NotYetRunMessage(
        string serverName,
        string collectorName,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc = null)
    {
        if (!InsideGrace(collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc, out var fromServiceStart))
        {
            return null;
        }

        /* #6932: inside the grace the collecting service's start gives, and not the one the server's first collection gives, the
           collector's first slot is one cadence after the service started. Say when it is due rather than when the server first
           collected, which is long ago and has nothing to do with this collector. */
        if (fromServiceStart && serviceStartedUtc is { } started)
        {
            var interval = CollectorScheduleDefaults.All[collectorName].FrequencyMinutes;
            return $"The {collectorName} collector has not had its first run against {serverName} yet. The collecting service " +
                   $"started at {UtcText(started)}, and by default this collector runs {CadenceText(interval)}, so its first run " +
                   $"is due at about {UtcText(started.AddMinutes(interval))}.";
        }

        var everyMinutes = CollectorScheduleDefaults.All[collectorName].FrequencyMinutes;
        var cadence = everyMinutes == 0
            ? "when monitoring of the server starts, then " +
              CadenceText(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(everyMinutes))
            : CadenceText(everyMinutes);

        return $"The {collectorName} collector has not run against {serverName} yet. The server started collecting at " +
               $"{UtcText(serverFirstCollectedUtc)} and last collected at {UtcText(serverLastCollectedUtc)}, and by default " +
               $"this collector runs {cadence}.";
    }

    /// <summary>
    /// How <see cref="NotYetRunMessage"/> words a cadence in minutes, the one formatter every ending uses: "every minute",
    /// "every N minutes" below an hour, "every hour" or "every H hours" for whole hours, and "every N minutes" otherwise.
    /// </summary>
    internal static string CadenceText(int everyMinutes)
    {
        if (everyMinutes == 1)
        {
            return "every minute";
        }

        if (everyMinutes >= 60 && everyMinutes % 60 == 0)
        {
            var hours = everyMinutes / 60;
            return hours == 1 ? "every hour" : $"every {hours.ToString(CultureInfo.InvariantCulture)} hours";
        }

        return $"every {everyMinutes.ToString(CultureInfo.InvariantCulture)} minutes";
    }

    /// <summary>Which answer <see cref="GatedOffMessage"/> gives from the stored facts.</summary>
    private enum GatedOffCase
    {
        /// <summary>No answer: the server has collected nothing, or the collector ran recently.</summary>
        None,

        /// <summary>The collector ran, then fell more than <see cref="GoneDarkHours"/> behind the server.</summary>
        GoneDark,

        /// <summary>The collector has no run yet, and it is inside its first-run grace.</summary>
        NotYetDue,

        /// <summary>The collector has no run at all, and it was due.</summary>
        NeverRan,
    }

    /// <summary>
    /// The one classification behind both <see cref="GatedOffMessage"/> and <see cref="GatedOffStatusWord"/>, so a
    /// sentence and its status word cannot disagree.
    /// </summary>
    private static GatedOffCase ClassifyGatedOff(
        string collectorName,
        DateTime? collectorLastRunUtc,
        DateTime? serverLastCollectedUtc,
        DateTime? serverFirstCollectedUtc,
        DateTime? serviceStartedUtc)
    {
        if (serverLastCollectedUtc is not { } lastCollected)
        {
            return GatedOffCase.None;
        }

        if (collectorLastRunUtc is { } lastRun)
        {
            /* A collector still being invoked is at most one cadence behind the sweep that collected the
               server, so anything inside the cutoff is an ordinary gap and this arm must stand aside. Only a
               collector the dispatcher has stopped reaching for can fall this far behind a server that is
               still collecting. */
            return (lastCollected - lastRun).TotalHours <= GoneDarkHours
                ? GatedOffCase.None
                : GatedOffCase.GoneDark;
        }

        return IsInsideFirstRunGrace(collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc)
            ? GatedOffCase.NotYetDue
            : GatedOffCase.NeverRan;
    }

    /// <summary>
    /// Maps a last-run row: collector last run, server last and first collection, each null or UTC. Lite, the service
    /// and the viewer share it, so one test can drive it with a <see cref="DataTableReader"/>.
    /// </summary>
    public static (DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)
        CollectorLastRunFrom(IDataRecord row) =>
        (UtcOrNull(row, 0), UtcOrNull(row, 1), UtcOrNull(row, 2));

    private static DateTime? UtcOrNull(IDataRecord row, int ordinal) =>
        row.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(row.GetDateTime(ordinal), DateTimeKind.Utc);

    /// <summary>
    /// One database's Query Store state from <c>query_store_health</c>. <paramref name="ActualState"/> matters, since
    /// DESIRED READ_WRITE with ACTUAL READ_ONLY is a silent failure.
    /// </summary>
    /// <param name="ReadonlyReason">The engine's <c>readonly_reason</c> bitmap, or null when not read. Bit 8 is a secondary replica.</param>
    /// <param name="CapturedUtc">When the state was captured. After <see cref="NewestCapture"/> only a state older than the answer's own time keeps it.</param>
    public readonly record struct QueryStoreDatabaseState(
        string DatabaseName, string? ActualState, long? IntervalLengthMinutes = null, int? ReadonlyReason = null, DateTime? CapturedUtc = null)
    {
        internal string NameAndAge => DatabaseName + DescribeObserved(CapturedUtc);
    }

    /// <summary>
    /// How far before the server's newest capture a picked database's own newest capture may lie (#13645): three intervals of the collector, at
    /// least two days. A database dropped before that has no state.
    /// </summary>
    public static int QueryStoreStateLookbackMinutes(int? intervalMinutes) => (int)Math.Min(Math.Max(3L * (intervalMinutes ?? 0), 2 * 1440), int.MaxValue);

    /// <summary>The newest capture time of <paramref name="states"/>, and the states with their own time only where it is older (#13645).</summary>
    public static (List<QueryStoreDatabaseState> States, DateTime? ObservedUtc) NewestCapture(IReadOnlyList<QueryStoreDatabaseState> states)
    {
        ArgumentNullException.ThrowIfNull(states);
        var newest = states.Max(s => s.CapturedUtc);
        return (states.Select(s => s.CapturedUtc < newest ? s : s with { CapturedUtc = null }).ToList(), newest);
    }

    /// <summary>The Query Store statistics interval when no database reports one: the engine's default.</summary>
    public const int DefaultQueryStoreIntervalMinutes = 60;

    /// <summary>The <c>collection_log</c> status of a collector run that completed.</summary>
    public const string CollectorSuccessStatus = "SUCCESS";

    /// <summary>
    /// The answer for a server with no Query Store samples yet that looks healthy (#6181), else null. The collector
    /// ships closed intervals, so a new server stores nothing until its first interval closes. Needs a READ_WRITE
    /// database and a successful latest run.
    /// </summary>
    public static string? QueryStoreFirstIntervalMessage(
        string serverName,
        IReadOnlyList<QueryStoreDatabaseState> states,
        string? collectorStatus,
        DateTime? observedUtc)
    {
        if (states is null || states.Count == 0)
        {
            return null;
        }

        if (!string.Equals(collectorStatus?.Trim(), CollectorSuccessStatus, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var collecting = states.Where(s => IsCollecting(s.ActualState)).ToList();
        if (collecting.Count == 0)
        {
            return null;
        }

        var longest = collecting
            .Where(s => s.IntervalLengthMinutes is > 0)
            .Select(s => s.IntervalLengthMinutes!.Value)
            .DefaultIfEmpty(0)
            .Max();
        var interval = longest > 0
            ? $"its interval on this server is {longest.ToString(CultureInfo.InvariantCulture)} minutes"
            : $"within the Query Store interval ({DefaultQueryStoreIntervalMinutes} minutes by default)";

        return $"Query Store is on for {serverName}{DescribeObserved(observedUtc)} and the query_store collector's last " +
               "run succeeded, but no Query Store sample has been stored yet. Query Store data arrives when its current " +
               $"interval closes ({interval}). This is not a sign that Query Store is off. Check again after that; " +
               "get_query_store_health shows its state.";
    }

    /// <summary>
    /// #13018: a Query Store range that ends before the server's stored history starts, when nothing shows that the server was collected
    /// before the range. The first-interval answer is for a server with no sample at all.
    /// </summary>
    public static string QueryStoreRangeBeforeHistoryMessage(DateTime rangeStart, DateTime rangeEnd, DateTime historyStart, string dataKind) =>
        string.Format(
            CultureInfo.InvariantCulture,
            "This window ({0:MMM d} to {1:MMM d}) is older than this server's {3}, which starts {2:MMM d}, so there is nothing to compare. "
            + "Nothing shows that Query Store was collected for this server before this window began, so this is NOT a report of zero regressions. "
            + "Ask for a window that starts after {2:MMM d}.",
            rangeStart, rangeEnd, historyStart, dataKind);

    /// <summary>#13018: a server with stored Query Store samples and none in the range or its baseline.</summary>
    public static string QueryStoreNothingInRangeMessage(string serverName, DateTime rangeStart, DateTime rangeEnd) =>
        string.Format(
            CultureInfo.InvariantCulture,
            "{0} has Query Store samples, but none between {1:yyyy-MM-dd HH:mm}Z and {2:yyyy-MM-dd HH:mm}Z (this window and its baseline), so there is "
            + "nothing to compare and this is NOT a report of zero regressions. get_collection_health shows whether the collector was running then.",
            serverName, rangeStart, rangeEnd);

    /// <summary>
    /// #13018: a plain read of a range with no rows, on a server whose Query Store history lies outside it. <paramref name="historyStart"/> is where
    /// the history that can be read starts, or null when unknown. <paramref name="watchSentence"/> is the watched-range sentence, or null.
    /// </summary>
    public static string QueryStoreOutsideHistoryMessage(
        string serverName, DateTime rangeStart, DateTime rangeEnd, DateTime? historyStart, string dataKind, string? watchSentence)
    {
        var held = string.Create(
            CultureInfo.InvariantCulture,
            $"{serverName} has Query Store history, but none of it falls between {rangeStart:yyyy-MM-dd HH:mm}Z and {rangeEnd:yyyy-MM-dd HH:mm}Z.");
        var before = historyStart is { } start && start >= rangeEnd
            ? string.Create(CultureInfo.InvariantCulture, $" This window ends before this server's {dataKind}, which can be read from {start:yyyy-MM-dd HH:mm}Z.")
            : "";
        return held + before + (watchSentence is null ? "" : " " + watchSentence);
    }

    /// <summary>
    /// The explanation when every recorded state says Query Store is not collecting, else null. Null for an empty
    /// snapshot or any READ_WRITE database. The caller passes only the databases its read covered.
    /// </summary>
    public static string? QueryStoreDisabledMessage(
        string serverName,
        IReadOnlyList<QueryStoreDatabaseState> states,
        DateTime? observedUtc,
        bool pastRange = false)
    {
        if (states is null || states.Count == 0)
        {
            return null;
        }

        if (states.Any(s => IsCollecting(s.ActualState)))
        {
            return null;
        }

        var observed = DescribeObserved(observedUtc);
        if (pastRange)
        {
            /* #13447: the newest snapshot up to the range's end says nothing about the time before it, nor about today. */
            return $"At the end of this range Query Store was not recording on {Describe(states.ToList())} of {serverName}: the newest stored state up to " +
                   $"then{observed} was {string.Join(", ", states.Select(s => string.IsNullOrWhiteSpace(s.ActualState) ? "unknown" : s.ActualState).Distinct(StringComparer.OrdinalIgnoreCase))}.";
        }

        var errored = states.Where(s => IsErrored(s.ActualState)).ToList();
        var readOnly = states.Where(s => IsReadOnly(s.ActualState)).ToList();
        var off = states.Where(s => !IsErrored(s.ActualState) && !IsReadOnly(s.ActualState)).ToList();

        /* THREE not-collecting states, and each of them has a different remedy. ERROR and READ_ONLY are both
           states a database reaches AFTER being configured, so the OFF wording — "turn it on" — is not just
           unhelpful there, it is an instruction to re-issue an ALTER that is already in effect and will
           silently no-op. The ordering is by how badly the OFF wording would mislead: ERROR is a database
           whose Query Store broke, which is the one nobody would guess from "not enabled". */
        if (errored.Count > 0)
        {
            return $"Query Store is in the ERROR state on {Describe(errored)} of {serverName}{observed}, and " +
                   "no database this read covers is recording. ERROR is not OFF: Query Store WAS configured " +
                   "and stopped on its own after an internal failure, so its desired state is typically still " +
                   "READ_WRITE and ALTER DATABASE [name] SET QUERY_STORE = ON is already in effect and will " +
                   "not repair it. Run sys.sp_query_store_consistency_check inside the affected database " +
                   "first; if that does not clear it, ALTER DATABASE [name] SET QUERY_STORE CLEAR, or cycle " +
                   "it OFF and back ON, both of which discard the Query Store data already held. " +
                   PreconditionEpilogue;
        }

        /* READ_ONLY before OFF for the same reason: the database WAS configured and stopped collecting on
           its own, and saying "Query Store is off" about a database whose desired state is READ_WRITE sends
           the operator to re-run an ALTER that is already in effect. */
        if (readOnly.Count > 0)
        {
            /* #8541: readonly_reason says why. A database whose reason carries the secondary-replica bit is READ_ONLY because
               of its role, and no storage setting changes that, so it is named with that cause; the storage cap advice goes
               only to a READ_ONLY database without the bit. */
            var secondary = readOnly.Where(s => ((s.ReadonlyReason ?? 0) & ReadableSecondaryReadonlyBit) != 0).ToList();
            if (secondary.Count == readOnly.Count)
            {
                return $"Query Store is READ_ONLY on {Describe(readOnly)} of {serverName}{observed} because " +
                       (readOnly.Count == 1 ? "the database is a secondary replica" : "each database is a secondary replica") +
                       " (readonly_reason 8), and no database this read covers is in READ_WRITE. READ_ONLY is a " +
                       "secondary replica's normal state, not a fault: its Query Store is the primary's, replicated, " +
                       "and no setting on this server makes it writable, so there is no storage cap to raise and no " +
                       "ALTER DATABASE to run here. Read Query Store on the primary. get_query_store_health shows " +
                       "each database's readonly_reason.";
            }

            if (secondary.Count > 0)
            {
                var capped = readOnly.Where(s => ((s.ReadonlyReason ?? 0) & ReadableSecondaryReadonlyBit) == 0).ToList();
                return $"Query Store is READ_ONLY and recording nothing new on {Names(capped)} of {serverName}{observed}, " +
                       $"{capped.Count.ToString(CultureInfo.InvariantCulture)} of the {states.Count.ToString(CultureInfo.InvariantCulture)} " +
                       "databases this read covers, and none of them is in READ_WRITE. A READ_ONLY Query Store still answers " +
                       "queries about what it already holds, which is why this looks like a quiet server rather than a " +
                       $"stopped one. For {Names(capped)} it is almost always the storage cap: check readonly_reason with " +
                       "get_query_store_health, raise MAX_STORAGE_SIZE_MB or clear space, then ALTER DATABASE [name] SET " +
                       "QUERY_STORE (OPERATION_MODE = READ_WRITE). " +
                       (secondary.Count == 1
                           ? $"{Names(secondary)} is READ_ONLY for another reason: it is a secondary replica (readonly_reason 8), its normal state, and needs no change. "
                           : $"{Names(secondary)} are READ_ONLY for another reason: each is a secondary replica (readonly_reason 8), its normal state, and needs no change. ") +
                       PreconditionEpilogue;
            }

            return $"Query Store is READ_ONLY and recording nothing new on {Describe(readOnly)} of " +
                   $"{serverName}{observed}, and no database this read covers is in READ_WRITE. A READ_ONLY " +
                   "Query Store still answers queries about what it already holds, which is why this looks " +
                   "like a quiet server rather than a stopped one. It is almost always the storage cap: " +
                   "check readonly_reason with get_query_store_health, raise MAX_STORAGE_SIZE_MB or clear " +
                   "space, then ALTER DATABASE [name] SET QUERY_STORE (OPERATION_MODE = READ_WRITE). " +
                   PreconditionEpilogue;
        }

        return $"Query Store is not enabled on {Describe(off)} of {serverName}{observed}, so there is nothing " +
               "for this read to return and no amount of waiting will change that. Turn it on with ALTER " +
               "DATABASE [name] SET QUERY_STORE = ON (OPERATION_MODE = READ_WRITE), and the query_store " +
               "collector starts storing runtime statistics on its next cycle. " +
               PreconditionEpilogue;
    }

    /// <summary>The engine's readable-secondary bit in <c>readonly_reason</c> (the same bit the collectors gate on, #1558).</summary>
    public const int ReadableSecondaryReadonlyBit = 8;

    /// <summary>
    /// Run note of a <c>query_store_hints</c> run where every Query Store database is a readable secondary (#8541).
    /// It stands after the health capture ages out.
    /// </summary>
    public const string QueryStoreAllSecondaryRunNote =
        "No database captured: every database whose Query Store is on is a read-only secondary replica (readonly_reason 8).";

    /// <summary>
    /// The <c>status</c> word for <see cref="QueryStoreDisabledMessage"/>: <see cref="NotCollectedStatusWord"/> for the
    /// secondary-replica message, which has no step to take, else <see cref="StatusWord"/>.
    /// </summary>
    public static string QueryStoreDisabledStatusWord(IReadOnlyList<QueryStoreDatabaseState> states)
    {
        if (states is null || states.Any(s => IsErrored(s.ActualState)))
        {
            return StatusWord;
        }

        var readOnly = states.Where(s => IsReadOnly(s.ActualState)).ToList();
        return readOnly.Count > 0 && readOnly.All(s => ((s.ReadonlyReason ?? 0) & ReadableSecondaryReadonlyBit) != 0)
            ? NotCollectedStatusWord
            : StatusWord;
    }

    /// <summary>Database names alone, for a sentence about some of the databases a read covers: "A", "A and B", "A, B and C", or the first three and how many more.</summary>
    private static string Names(IReadOnlyList<QueryStoreDatabaseState> states)
    {
        var names = states.Select(s => s.NameAndAge).ToList();
        return names.Count switch
        {
            1 => names[0],
            2 => $"{names[0]} and {names[1]}",
            3 => $"{names[0]}, {names[1]} and {names[2]}",
            _ => $"{names[0]}, {names[1]}, {names[2]} and {(names.Count - 3).ToString(CultureInfo.InvariantCulture)} more",
        };
    }

    /// <summary>The <c>status</c> word of <see cref="QueryStoreReadableSecondaryMessage"/>: the data is not collected here, and the reason is not a fault to repair.</summary>
    public const string NotCollectedStatusWord = "not_collected";

    /// <summary>
    /// The reason a Query Store read on a readable secondary is empty, else null (#6554, #6252). Every counted database
    /// must carry readonly_reason bit 8: an instance whose role reads Secondary can host non-AG databases, and RDS read
    /// replicas read Standalone. tempdb and OFF databases do not count. Only when none is left does the collected AG
    /// role decide. Null when a replica is configured.
    /// </summary>
    /// <param name="healthDatabases">Databases in the newest <c>query_store_health</c> capture, leaving out tempdb and any database whose Query Store is OFF.</param>
    /// <param name="healthSecondaryDatabases">Of those, how many carry <see cref="ReadableSecondaryReadonlyBit"/>.</param>
    /// <param name="settingClause">Why the product does not read it, and the setting that changes that (product specific).</param>
    public static string? QueryStoreReadableSecondaryMessage(
        string serverName,
        string? agReplicaRole,
        int healthDatabases,
        int healthSecondaryDatabases,
        bool replicaConfigured,
        string settingClause)
    {
        if (replicaConfigured)
        {
            return null;
        }

        // The newest health capture decides when it has rows: the collectors skip a secondary's databases, so a database
        // in the capture that is not flagged secondary is one Query Store is still read for (an instance whose role reads
        // Secondary can host databases outside any availability group), and an empty read there is not "nothing can be read".
        // The role decides only when the capture has no database Query Store is read for (tempdb and OFF databases do not count).
        bool secondary;
        if (healthDatabases > 0)
        {
            secondary = healthSecondaryDatabases == healthDatabases;
        }
        else
        {
            secondary = string.Equals(agReplicaRole?.Trim(), "Secondary", StringComparison.OrdinalIgnoreCase);
        }

        if (!secondary)
        {
            return null;
        }

        return $"Query Store is not collected for {serverName}: it is a readable secondary, and {settingClause} " +
               "READ_ONLY is a secondary's normal state, not a fault, and its Query Store is the primary's, replicated. " +
               "An empty read here means nothing was collected, not that nothing ran.";
    }

    /// <summary>
    /// Suffix for an empty Query Store read when some database in scope is not READ_WRITE (#6074), else null. Per
    /// database and suffix only, unlike <see cref="QueryStoreDisabledMessage"/>.
    /// </summary>
    public static string? QueryStoreNotWritingHint(IReadOnlyList<QueryStoreDatabaseState> states, DateTime? observedUtc)
    {
        if (states is null || states.Count == 0)
        {
            return null;
        }

        var notWriting = states.Where(s => !IsCollecting(s.ActualState)).ToList();
        if (notWriting.Count == 0)
        {
            return null;
        }

        var named = string.Join(", ", notWriting.Take(3).Select(s =>
            $"{s.NameAndAge} ({(string.IsNullOrWhiteSpace(s.ActualState) ? "no state recorded" : s.ActualState!.Trim().ToUpperInvariant())})"));
        var more = notWriting.Count > 3 ? $" and {notWriting.Count - 3} more" : string.Empty;

        return $" Query Store is not READ_WRITE on {named}{more}{DescribeObserved(observedUtc)}, so it records nothing new there and " +
               "an empty read can mean that rather than a quiet database. get_query_store_health shows the actual and " +
               "desired state and the read-only reason.";
    }

    /// <summary>
    /// Note for a Query Store read that returned rows from a database in ERROR state (#7675), which keeps its old rows.
    /// Only databases in <paramref name="rowDatabases"/> count (null means all).
    /// </summary>
    public static string? QueryStoreErrorNote(IReadOnlyList<QueryStoreDatabaseState> states, DateTime? observedUtc, IEnumerable<string>? rowDatabases)
    {
        if (states is null || states.Count == 0)
        {
            return null;
        }

        HashSet<string>? wanted = rowDatabases is null ? null : new HashSet<string>(rowDatabases, StringComparer.OrdinalIgnoreCase);
        var errored = states.Where(s => IsErrored(s.ActualState) && (wanted is null || wanted.Contains(s.DatabaseName))).ToList();
        if (errored.Count == 0)
        {
            return null;
        }

        var named = string.Join(", ", errored.Take(3).Select(s => s.NameAndAge));
        var more = errored.Count > 3 ? $" and {errored.Count - 3} more" : string.Empty;
        var noun = errored.Count == 1 ? "database" : "databases";
        return $"These rows come from a Query Store in the ERROR state on the {noun} {named}{more}{DescribeObserved(observedUtc)}. " +
               "It stopped on an internal error, so its newest rows are old and nothing new is being recorded there. " +
               "Turn Query Store off and on again, or run sp_query_store_consistency_check. get_query_store_health shows the state.";
    }

    /// <summary>
    /// Only READ_WRITE records new runtime statistics. ALL_TRANSACTIONS and friends are capture modes, not states.
    /// An unrecognised value counts as collecting, so it cannot manufacture a precondition claim.
    /// </summary>
    private static bool IsCollecting(string? actualState) =>
        !string.IsNullOrWhiteSpace(actualState)
        && !IsReadOnly(actualState)
        && !IsErrored(actualState)
        && !actualState.Equals("OFF", StringComparison.OrdinalIgnoreCase);

    private static bool IsReadOnly(string? actualState) =>
        actualState is not null && actualState.Equals("READ_ONLY", StringComparison.OrdinalIgnoreCase);

    private static bool IsErrored(string? actualState) =>
        actualState is not null && actualState.Equals("ERROR", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The databases, named rather than counted, up to three — a count alone leaves the reader with another
    /// query to run before they can act, and three is where the sentence stops being readable.
    /// </summary>
    private static string Describe(List<QueryStoreDatabaseState> states)
    {
        var named = string.Join(", ", states.Take(3).Select(s => s.NameAndAge));
        var noun = states.Count == 1 ? "database" : "databases";

        return states.Count <= 3
            ? $"the {noun} this read covers ({named})"
            : $"all {states.Count} databases this read covers ({named} and {states.Count - 3} more)";
    }

    /// <summary>
    /// The observation instant as a parenthetical, or nothing when unknown. A precondition is a claim about now made from a stored
    /// measurement, so the reader needs its age to judge whether an hour-old snapshot still describes their server.
    /// </summary>
    private static string DescribeObserved(DateTime? observedUtc) =>
        observedUtc is { } when
            ? $" (as of {DateTime.SpecifyKind(when, DateTimeKind.Utc).ToString("u", CultureInfo.InvariantCulture)})"
            : string.Empty;

    private static string UtcText(DateTime? instant)
    {
        return instant is { } when
            ? DateTime.SpecifyKind(when, DateTimeKind.Utc).ToString("u", CultureInfo.InvariantCulture)
            : string.Empty;
    }

    /// <summary>The stored explanation, quoted. Empty when the runner recorded none.</summary>
    private static string DescribeServerAnswer(string? errorMessage) =>
        string.IsNullOrWhiteSpace(errorMessage)
            ? string.Empty
            : $" The server said: {errorMessage.Trim()}";

    /// <summary>
    /// msdb objects each collector reads through its own grant, which an ordinary install lacks (#6932). Spelled
    /// as <c>MonitoringGrantScript</c> grants them, and a test holds the two together.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, IReadOnlyList<(string Permission, string Object)>> MsdbGrantsByCollector =
        new Dictionary<string, IReadOnlyList<(string Permission, string Object)>>(StringComparer.Ordinal)
        {
            ["agent_alerts"] = [("SELECT", "dbo.sysalerts"), ("SELECT", "dbo.sysnotifications")],
            ["database_protection"] = [("SELECT", "dbo.backupset")],
            ["job_history"] = [("SELECT", "dbo.sysjobs"), ("SELECT", "dbo.sysjobhistory"), ("SELECT", "dbo.syscategories")],
            ["running_jobs"] = [("SELECT", "dbo.sysjobs"), ("SELECT", "dbo.sysjobactivity"), ("SELECT", "dbo.sysjobhistory"), ("SELECT", "dbo.syssessions")],
            ["agent_status"] = [("SELECT", "dbo.sysjobs"), ("SELECT", "dbo.sysjobschedules"), ("EXECUTE", "dbo.agent_datetime")],
        };

    /// <summary>
    /// The sentence naming the grants a refused msdb collector needs, else empty (#6932). Lists every object it
    /// reads, since a login missing one often misses the others.
    /// </summary>
    internal static string MsdbGrantSentence(string collectorName, bool isCloudSql = false)
    {
        if (!MsdbGrantsByCollector.TryGetValue(collectorName, out var grants))
        {
            return string.Empty;
        }

        if (isCloudSql)
        {
            return "If that is a permission denial, it stays: Google Cloud SQL does not let the monitoring login be given more msdb rights. ";
        }

        var parts = new List<string>();
        foreach (var byPermission in grants.GroupBy(g => g.Permission, StringComparer.Ordinal))
        {
            parts.Add(byPermission.Key + " on " + JoinWithAnd(byPermission.Select(g => "msdb." + g.Object).ToList()));
        }

        return "If that is a permission denial, grant " + JoinWithAnd(parts) +
               " to the monitoring login. The next run uses it. ";
    }

    private static string JoinWithAnd(List<string> items) =>
        items.Count <= 2
            ? string.Join(" and ", items)
            : string.Join(", ", items.Take(items.Count - 1)) + " and " + items[^1];

    private static string CapturePathOf(string collectorName) =>
        CollectorEngineCapability.CapturePathByCollector.TryGetValue(collectorName, out var described)
            ? described
            : "the data this read is served from";
}
