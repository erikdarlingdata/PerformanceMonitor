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
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The third kind of nothing (#2546): a read whose surface is absent because a runtime precondition on the monitored
/// server is unsatisfied (a capture session not running, a source object or extension never created, a refused grant,
/// Query Store off), with the one sentence both SKUs return for it.
///
/// <para>Engine edition (#2511) and kind (#2536) are fixed for a connection and mean "can never run here". A
/// precondition is mutable and actionable: an operator can start the session or issue the GRANT while the service runs.
/// An <c>AppliesTo</c> gate decided at connect time would ignore the fix we recommended, so it is answered at read time,
/// from <c>collection_log</c>'s classified status and the hourly <c>query_store_health</c> snapshot. No new probe hits a
/// monitored server.</para>
///
/// <para>The remedy text is framed here, not authored here. For a degraded run the runners already write the actionable
/// sentence into <c>collection_log.error_message</c> (SQLSTATE 42P01 says <c>CREATE EXTENSION</c>, the Azure
/// service-objective hint explains an error 300). This class quotes what the server said.</para>
///
/// <para>Order at a call site: capability, then precondition, then the read's own miss. A permanent engine gap wins, since a
/// precondition message on an engine that has no session is the defect #2511 was filed about. Both are asked after the
/// read, never before, for the reason <c>DarlingEngineCapability</c> documents: a server whose recorded state disagrees with
/// its rows still gets its data.</para>
/// </summary>
public static class CollectorRuntimePrecondition
{
    /// <summary>
    /// The miss word. Not <c>empty</c> (we looked and found nothing, which is false here), not <c>unavailable</c> (it sends
    /// someone to collection health, where the collector is running fine), and not <c>not_collected</c> (the permanent answer,
    /// while this one can be fixed).
    /// </summary>
    public const string StatusWord = "precondition";

    /// <summary>
    /// The <c>collection_log</c> status meaning the Extended Events session a collector reads is absent or stopped on the
    /// monitored server, so the tolerant reader came back with nothing to say.
    ///
    /// <para>Frozen into a materialized aggregate (#3893). This word (through <see cref="NamedSkipStatusSqlList"/>,
    /// last_non_skip_time) is baked into <c>collect.collection_health_hourly</c>
    /// (<c>TimescaleSupport.CreateCollectionHealthHourlySql</c>), which serves the fleet collection-health read. Changing it
    /// leaves a week of materialized buckets on the old meaning, so the aggregate must be dropped and rebuilt (<c>CREATE ...
    /// IF NOT EXISTS</c> will not redefine it) or the fleet card bands under the old predicate (#3698).
    /// <c>CollectionHealthAggregateTests</c> pins the CREATE's expressions to <c>DarlingFleetReader.FleetCollectionHealthSql</c>'s,
    /// not the buckets on disk.</para>
    /// </summary>
    public const string CaptureSessionMissingStatus = "SESSION_MISSING";

    /// <summary>
    /// The <c>collection_log</c> status the runners use for every non-fatal degradation: a denied grant, a missing source
    /// object, a feature the platform lacks or a parameter group switched off. One bucket with several meanings, so the message
    /// quotes the stored explanation. A missing extension a collector declares has its own status
    /// (<see cref="ExtensionMissingStatus"/>) because its remedy is never a grant (#3240).
    ///
    /// <para>Frozen into <c>collect.collection_health_hourly</c> like <see cref="CaptureSessionMissingStatus"/> (#3893),
    /// through <see cref="NamedSkipStatusSqlList"/> and as the literal permission_denied_count counts. Changing it needs the
    /// aggregate dropped and rebuilt.</para>
    /// </summary>
    public const string DegradedStatus = "PERMISSIONS";

    /// <summary>
    /// The <c>collection_log</c> status meaning a PostgreSQL extension the collector declares
    /// (<c>ICollectorSchemaInfo.RequiredPgExtensions</c>) is not installed where it connects, so the run degraded to a named
    /// non-fatal skip (#3240). Split from <see cref="DegradedStatus"/> because those rows banded <c>NO_PERMISSIONS</c> and hinted
    /// at <c>pg_monitor</c>, while the only remedy is <c>CREATE EXTENSION</c> (after <c>shared_preload_libraries</c> where the
    /// declaration says so), and an optional extension left uninstalled is a legitimate resting state. The stored message names the
    /// extension.
    ///
    /// <para>Frozen into <c>collect.collection_health_hourly</c> like <see cref="CaptureSessionMissingStatus"/> (#3893),
    /// through <see cref="NamedSkipStatusSqlList"/> and as the literal extension_missing_count counts. Changing it needs the
    /// aggregate dropped and rebuilt.</para>
    /// </summary>
    public const string ExtensionMissingStatus = "EXTENSION_MISSING";

    /// <summary>
    /// The named skip vocabulary: every <c>collection_log</c> status meaning the run was neither a result nor a fault, but a
    /// deliberate stand-down because a runtime precondition on the monitored server was unsatisfied.
    ///
    /// <para>Each entry is the constant, not the word, so renaming a status moves the set and
    /// <see cref="NamedSkipStatusSqlList"/> with it. A hand-listed copy would read the next split-out status as an ordinary
    /// outcome.</para>
    ///
    /// <para><c>ERROR</c>, <c>YIELDED</c> and <c>ABANDONED</c> are out: an ERROR is a monitoring fault, a YIELDED is the
    /// lock-timeout guard firing on a contended target (transient), and an ABANDONED is the wall-clock budget giving up, with its
    /// own count and WARNING band. An operator cannot satisfy any of them on the monitored server.</para>
    /// </summary>
    public static readonly IReadOnlySet<string> NamedSkipStatuses =
        new HashSet<string>(StringComparer.Ordinal)
        {
            ExtensionMissingStatus,
            DegradedStatus,
            CaptureSessionMissingStatus,
        };

    /// <summary>
    /// <see cref="NamedSkipStatuses"/> as a quoted, comma-separated SQL <c>IN</c> list for the health reads that ask the
    /// store the same question (#3819).
    ///
    /// <para>A <c>const</c> built from the three constants, because its consumers are <c>const</c> interpolated strings (the
    /// shape <c>EnumeratedCollectorDriver.AbandonedRunPredicateSql</c> is consumed in). The SQL cannot carry a word this class
    /// does not declare. Ordered as declared, not sorted, so the text does not depend on a collation. A pin holds this string and
    /// <see cref="NamedSkipStatuses"/> to the same membership.</para>
    ///
    /// <para>Frozen into <c>collect.collection_health_hourly</c> like <see cref="CaptureSessionMissingStatus"/> (#3893), as is
    /// adding a fourth status to <see cref="NamedSkipStatuses"/>. Changing it needs the aggregate dropped and rebuilt.</para>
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
    /// How long a collector has to have gone dark (no run of any kind, measured against the server's own most recent collection)
    /// before <see cref="GatedOffMessage"/> calls its gate off.
    ///
    /// <para>The same cutoff <c>CollectorHealthClassifier.FailingThresholdHours</c> yields for this collector, so the
    /// <c>STOPPED</c> band and this sentence agree about every server between two cutoffs. Held here because this assembly
    /// references nothing, and a test pins the two equal.</para>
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
    /// What could stop the agent_alerts collector, as <c>get_agent_alerts</c> words it (#6874). The engine edition is answered
    /// first (Azure SQL Database and Managed Instance are <c>not_collected</c>), leaving AWS RDS, which reports an ordinary
    /// edition and so looks like plain SQL Server.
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
    /// The epilogue for a precondition whose fact is read once when the server connects and cached for that connection's life,
    /// so the collector cannot re-derive it every cycle.
    ///
    /// <para><see cref="PreconditionEpilogue"/> promises "nothing to restart on the monitoring side", which is false for these
    /// arms. The <c>SESSION_MISSING</c> arm is not one of them: the app recreates a missing capture session within the hour, so it
    /// ends on <see cref="PreconditionEpilogue"/>.</para>
    /// </summary>
    private const string ConnectScopedEpilogue =
        "This is a runtime PRECONDITION, not a permanent engine capability gap and not a collection outage: " +
        "it can be satisfied on the monitored server. But unlike most preconditions this one is NOT " +
        "re-derived every cycle: it is read once when the service connects to this server and cached for " +
        "that connection's life, so satisfying it is not enough on its own: the service has to reconnect " +
        "(restart it, or change this server's configuration, which drops the cached connection) before " +
        "collection resumes. Retrying this read before that will return exactly this answer again.";

    /// <summary>
    /// The precondition explanation for a read whose collector's most recent run recorded one, or <c>null</c> so the caller falls
    /// through to its own miss vocabulary.
    ///
    /// <para>Only the latest run is consulted: a precondition is a current state, and a <c>SESSION_MISSING</c> from three days
    /// ago on a collector that has succeeded since is a stale gate.</para>
    ///
    /// <para>Every other status answers null. <c>SUCCESS</c> is the read's <c>empty</c>, <c>ERROR</c> is collection health's
    /// business and belongs in <c>unavailable</c>, and <c>YIELDED</c> is the lock-timeout guard on a contended server, a transient
    /// skip nobody sets or clears.</para>
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read that missed.</param>
    /// <param name="status">The <c>collection_log</c> status of that collector's most recent run.</param>
    /// <param name="errorMessage">That run's stored explanation, the sentence the runner already wrote.</param>
    /// <param name="observedUtc">When that run happened, so the reader can judge how current this is.</param>
    public static string? CollectionOutcomeMessage(
        string serverName,
        string collectorName,
        string? status,
        string? errorMessage,
        DateTime? observedUtc) =>
        BuildCollectionOutcome(serverName, collectorName, status, errorMessage, observedUtc, forReader: false);

    /// <summary>
    /// The sentence the DEGRADED answer closes on for an MCP client (#6869): it tells a caller what to do with the stored
    /// sentence. <see cref="CollectionOutcomeReaderMessage"/> leaves it out, and so does <c>runtimePreconditionText</c> in
    /// plain-text.js.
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
        bool forReader)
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
                   MsdbGrantSentence(collectorName) +
                   (forReader ? "" : DegradedClientSentence + " ") +
                   PreconditionEpilogue;
        }

        return null;
    }

    /// <summary>
    /// <see cref="CollectionOutcomeMessage"/> as a person reading a desktop panel or the web page should see it (#6861, #6764):
    /// the same classification, without the closing paragraph that labels itself a runtime PRECONDITION and without
    /// <see cref="DegradedClientSentence"/> (#6869), which only an MCP client can use. The web page cuts the MCP answer the same
    /// way (<c>runtimePreconditionText</c> in plain-text.js). Null where <see cref="CollectionOutcomeMessage"/> is null.
    /// </summary>
    public static string? CollectionOutcomeReaderMessage(
        string serverName,
        string collectorName,
        string? status,
        string? errorMessage,
        DateTime? observedUtc)
    {
        var message = BuildCollectionOutcome(serverName, collectorName, status, errorMessage, observedUtc, forReader: true);

        return message is not null && message.EndsWith(PreconditionEpilogue, StringComparison.Ordinal)
            ? message[..^PreconditionEpilogue.Length].TrimEnd()
            : message;
    }

    /// <summary>
    /// The explanation for a read whose collector is not being invoked on a server that is collecting other things, or null so the
    /// caller falls through to its own miss vocabulary. One answer for each case <see cref="ClassifyGatedOff"/> finds: gone dark
    /// (no run of any kind for longer than <see cref="GoneDarkHours"/>), never ran (no run at all once due), and not due yet
    /// (no run inside the first-run grace).
    ///
    /// <para>This arm exists because <see cref="CollectionOutcomeMessage"/> reports what a last run recorded, and a collector whose
    /// <c>AppliesTo</c> gate is off never runs and the runner writes nothing for it (a per-cycle row was thousands a day of
    /// noise). The read would fall through to <c>empty</c> and assert "No running SQL Agent jobs found" about a server we were
    /// never permitted to look at.</para>
    ///
    /// <para>The inference is recency, not existence. A collector with no run inside the window where the server kept collecting
    /// is not being invoked, and a gate is the only thing that does that. A <c>collection_log</c> row is not proof of a run: a
    /// store written before #2580 holds a zero-duration, zero-row <c>SUCCESS</c> for every cycle of these collectors, and a genuine
    /// gate flip leaves real pre-flip runs. An existence probe counts both and suppresses the declaration. Recency decays.</para>
    ///
    /// <para>Measured against the server's last collection, not the wall clock. A service that stopped collecting a server days ago
    /// leaves every collector equally stale, and a wall-clock comparison would call every gate off. That case is a collection
    /// outage and belongs in <c>unavailable</c>. A server that collected nothing at all answers null.</para>
    ///
    /// <para>A collector with no run is not called switched off before it was due (<see cref="IsInsideFirstRunGrace"/>). Inside
    /// the grace the answer is <see cref="NotYetRunMessage"/>, with <see cref="NotYetDueStatusWord"/> from
    /// <see cref="GatedOffStatusWord"/>. A caller that passes no first collection gets no grace.</para>
    ///
    /// <para>It cannot say which gate is off, because <c>HAS_DBACCESS('msdb')</c> and the RDS flag live on the cached connection,
    /// not the registry. It names the candidates and carries the connect-scoped epilogue, since the actionable candidate is a
    /// grant whose probe is cached for the connection's life.</para>
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read that missed.</param>
    /// <param name="gateCandidates">Operator-facing description of what could switch this collector off.</param>
    /// <param name="collectorLastRunUtc">This collector's most recent run of any status against this server, or null when none.</param>
    /// <param name="serverLastCollectedUtc">The server's most recent run by any collector, or null if none.</param>
    /// <param name="serverFirstCollectedUtc">The server's oldest run by any collector in the same store, or null when none. Null
    /// makes no first-run grace claim. It has no default, so a caller cannot drop the grace by leaving it out.</param>
    /// <param name="serviceStartedUtc">#6932: when the collecting service process started, or null where unknown. A collector added
    /// by an upgrade has no run and the server's first collection is long past, so without this the first slot after the restart
    /// reads as "switched off". See <see cref="IsInsideFirstRunGrace"/>.</param>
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
    /// <see cref="GatedOffMessage"/> as a person reading a desktop panel or the web page should see it (#6764): the same
    /// classification, worded for the reader. The two "not being invoked" arms (never ran, gone dark) become one line saying which
    /// data is missing, then <paramref name="gateCandidates"/> as written, then the two reconnect sentences that
    /// <see cref="ConnectScopedEpilogue"/> carries in the MCP answer. The gone-dark line drops the two observed instants, as the web
    /// page does. The first-run sentence is returned as <see cref="GatedOffMessage"/> gives it. The words match
    /// <c>runtimePreconditionText</c> in plain-text.js (PR #6760). Null where <see cref="GatedOffMessage"/> is null.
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

    /// <summary>
    /// #7410: the structured fields the web page builds its one plain sentence from, so it never reads the tool's message.
    /// <c>reason</c> is <c>extension_missing</c> (with <c>extensions</c>, the names the collector declares, and
    /// <c>restart_required</c> when one needs shared_preload_libraries), <c>source_unreadable</c> (a refused grant or a source this
    /// server lacks) or <c>capture_session_missing</c>. Null for any other status. Lite and Darling both call it, so a SQL Server
    /// collector's precondition reply carries the same fields on both.
    /// </summary>
    public static object? StructuredReason(string collectorName, string? status)
    {
        if (string.Equals(status, ExtensionMissingStatus, StringComparison.OrdinalIgnoreCase))
        {
            var required = CollectorCatalog.Find(collectorName)?.RequiredPgExtensions ?? Array.Empty<PgExtensionDependency>();
            return new
            {
                reason = "extension_missing",
                collector = collectorName,
                extensions = required.Select(r => r.ExtensionName).ToArray(),
                restart_required = required.Any(r => r.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries),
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
    /// #6453: the sentence for a read that found no stored rows while its collector is healthy, or null when it is not. Healthy is
    /// the newest <c>collection_log</c> run being <c>SUCCESS</c> with no note, or a note that is only measurement counts
    /// (<see cref="CollectorMeasurementNote.IsMeasurementsOnly"/>, #6903, a fact about the run and never a reason for zero rows).
    /// The ring-buffer truncation counts do not qualify, because the read was blind. The caller answers with <c>empty</c>, a true
    /// negative: a read that said <c>unavailable</c> beside <c>get_collection_health</c>'s "every run completed and its source
    /// returned no rows" sent the reader in a circle. Null for no run, a fault, a denial, a missing session, or a note that may
    /// explain the zero. Shared by Lite and Darling.
    /// </summary>
    /// <param name="serverName">The server as the caller named it.</param>
    /// <param name="collectorName">The collector serving the read.</param>
    /// <param name="what">What the read found none of, as a plural noun phrase.</param>
    /// <param name="status">The <c>collection_log</c> status of that collector's most recent run.</param>
    /// <param name="errorMessage">That run's stored note, if any.</param>
    /// <param name="observedUtc">When that run happened.</param>
    public static string? HealthyEmptyMessage(
        string serverName,
        string collectorName,
        string what,
        string? status,
        string? errorMessage,
        DateTime? observedUtc)
    {
        if (observedUtc is not DateTime at
            || !string.Equals(status, "SUCCESS", StringComparison.OrdinalIgnoreCase)
            || (!string.IsNullOrWhiteSpace(errorMessage) && !CollectorMeasurementNote.IsMeasurementsOnly(errorMessage)))
        {
            return null;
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
    /// The first-run grace, decided once for every surface in Lite, the Darling viewer and both MCP tools. A collector with no run
    /// is not overdue until the server's first collection plus its default cadence plus <see cref="FirstRunSlackMinutes"/>. A
    /// collector that runs when monitoring starts has cadence 0, so its grace is the slack alone, not its daily recapture
    /// (<see cref="CollectorScheduleDefaults.OnLoadRecaptureMinutes"/>). Measured against the server's last collection, as the
    /// gone-dark arm is, so a server that stopped collecting early stays inside the grace. False when either instant is null, for a
    /// collector with no default schedule, and for one that is off by default.
    /// </summary>
    public static bool IsInsideFirstRunGrace(
        string collectorName, DateTime? serverLastCollectedUtc, DateTime? serverFirstCollectedUtc, DateTime? serviceStartedUtc = null)
    {
        return InsideGrace(collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc, out _);
    }

    /// <summary>
    /// The grace test, and which instant it counted from. <paramref name="fromServiceStart"/> is true when only the collecting
    /// service's start (#6932) puts the collector inside the grace: a collector an upgrade adds has no run, and the grace from the
    /// server's first collection is spent. A collector that runs when monitoring starts (cadence 0) has no slot to wait for, so the
    /// service start never applies to it.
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
    /// The sentence for a collector with no run yet that is inside its first-run grace (<see cref="IsInsideFirstRunGrace"/>), or
    /// null outside it. Every surface that would say the collector never ran shows this one sentence instead. It names both
    /// collections, so a server that stopped collecting inside the grace reads as stopped, and the default cadence as the default,
    /// since a user may have changed the schedule. The times are UTC, marked "Z".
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
    /// The row a collector last-run read returns, in column order: the collector's last run, the server's last collection and the
    /// server's first collection. Each is null where the store has no such row, and UTC otherwise. Lite's read, the Darling service's
    /// read and the viewer's copy all map their row here, so one test can drive the mapping with a <see cref="DataTableReader"/>.
    /// </summary>
    public static (DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)
        CollectorLastRunFrom(IDataRecord row) =>
        (UtcOrNull(row, 0), UtcOrNull(row, 1), UtcOrNull(row, 2));

    private static DateTime? UtcOrNull(IDataRecord row, int ordinal) =>
        row.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(row.GetDateTime(ordinal), DateTimeKind.Utc);

    /// <summary>
    /// One database's Query Store configuration as the hourly <c>query_store_health</c> collector recorded it.
    /// <paramref name="ActualState"/> is what <c>sys.database_query_store_options</c> reports. DESIRED READ_WRITE with ACTUAL
    /// READ_ONLY is the classic silent failure, and the desired state would call that database healthy.
    /// </summary>
    /// <param name="ReadonlyReason">The engine's <c>readonly_reason</c> bitmap for the database, or null when it was not read.
    /// Bit 8 is a secondary replica, and the storage cap is another bit.</param>
    public readonly record struct QueryStoreDatabaseState(
        string DatabaseName, string? ActualState, long? IntervalLengthMinutes = null, int? ReadonlyReason = null);

    /// <summary>The Query Store statistics interval when no database reports one: the engine's default.</summary>
    public const int DefaultQueryStoreIntervalMinutes = 60;

    /// <summary>The <c>collection_log</c> status of a collector run that completed.</summary>
    public const string CollectorSuccessStatus = "SUCCESS";

    /// <summary>
    /// The answer for a Query Store read on a server that has never stored a Query Store sample, when the latest evidence says
    /// Query Store is on and the collector is healthy (#6181), or <c>null</c> so the caller keeps its "may be OFF" text.
    ///
    /// <para>The collector ships closed intervals and re-reads the open one only every
    /// <c>QueryStoreOpenIntervalState.RefreshEvery</c>, so a new server stores nothing until its first interval closes (60 minutes
    /// by default). Returned only when at least one database in scope is READ_WRITE in the latest health snapshot and the
    /// collector's latest run succeeded. An empty snapshot, an OFF, READ_ONLY or ERROR Query Store, or a failed or missing run
    /// returns null.</para>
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
    /// The precondition explanation for a Query Store read that came back empty on a server whose recorded per-database
    /// configuration says Query Store is not collecting, or <c>null</c> when it says nothing of the kind. It replaces the hedged
    /// "Query Store may not be enabled", which is equally true where Query Store is on and the window reached past raw retention.
    ///
    /// <para>Null when the snapshot is empty (the health collector may not have completed a cycle, or the server predates Query
    /// Store) and null when any database in scope reads READ_WRITE, since the emptiness then has another cause. The caller passes
    /// the states for the databases its read covered, so a per-database read gets that database's answer.</para>
    /// </summary>
    public static string? QueryStoreDisabledMessage(
        string serverName,
        IReadOnlyList<QueryStoreDatabaseState> states,
        DateTime? observedUtc)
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
    /// #8541: the collection_log note of a <c>query_store_hints</c> run that captured no database because every database whose
    /// Query Store is on is a readable secondary. It is the standing record once the <c>query_store_health</c> capture has aged
    /// out of retention.
    /// </summary>
    public const string QueryStoreAllSecondaryRunNote =
        "No database captured: every database whose Query Store is on is a read-only secondary replica (readonly_reason 8).";

    /// <summary>
    /// The <c>status</c> word that goes with <see cref="QueryStoreDisabledMessage"/> for the same states:
    /// <see cref="NotCollectedStatusWord"/> for the secondary-replica message (no database in ERROR, every READ_ONLY database
    /// carries the bit), since there is no step to take, and <see cref="StatusWord"/> otherwise.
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
        var names = states.Select(s => s.DatabaseName).ToList();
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
    /// #6554: the one-line reason a Query Store read on a readable secondary is empty, or <c>null</c> when the evidence does not say
    /// the server is one. The collectors skip every database whose <c>readonly_reason</c> has bit 8 (#6252 added the health row), so
    /// a secondary has no Query Store rows and "empty" or "READ_ONLY" would send the reader looking for a fault.
    ///
    /// <para>The server is a secondary when every database in its newest health capture that Query Store is read for carries the
    /// bit (an RDS read replica reads <c>Standalone</c> in the role). Any such database not flagged secondary makes the answer
    /// null whatever the role says, because an instance whose role reads <c>Secondary</c> can host databases outside any
    /// availability group. The on-prem health capture always holds tempdb (<c>database_id &gt; 4 OR database_id = 2</c>) with
    /// Query Store OFF, and an OFF database has nothing to read, so neither counts. Only when none is left does the collected
    /// <c>ag_replica_role</c> decide: <c>Secondary</c> is a secondary. Null when <paramref name="replicaConfigured"/> is true,
    /// since the read then comes from a replica and an empty read has another cause.</para>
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
    /// The sentence an empty Query Store read appends when the newest <c>query_store_health</c> row of a database in scope is not
    /// READ_WRITE (#6074), or <c>null</c> when every database in scope is collecting or no row was recorded.
    /// <see cref="QueryStoreDisabledMessage"/> is all-or-nothing, while this is per database and only a suffix, so it can ride on
    /// other empty answers (a tag that matched nothing, no history, a trend with no samples). It names
    /// <c>get_query_store_health</c>, which gives the desired state and <c>readonly_reason</c>.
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
            $"{s.DatabaseName} ({(string.IsNullOrWhiteSpace(s.ActualState) ? "no state recorded" : s.ActualState!.Trim().ToUpperInvariant())})"));
        var more = notWriting.Count > 3 ? $" and {notWriting.Count - 3} more" : string.Empty;

        return $" Query Store is not READ_WRITE on {named}{more}{DescribeObserved(observedUtc)}, so it records nothing new there and " +
               "an empty read can mean that rather than a quiet database. get_query_store_health shows the actual and " +
               "desired state and the read-only reason.";
    }

    /// <summary>
    /// The note a Query Store read that returned rows carries when a database those rows come from is in the ERROR state (#7675),
    /// or <c>null</c> when none is. <see cref="QueryStoreNotWritingHint"/> speaks only on an empty read, and an ERROR store keeps its
    /// old rows. Only a database that <paramref name="rowDatabases"/> names counts (null means every database in
    /// <paramref name="states"/>), so a sibling in error does not mark a healthy database's rows.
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

        var named = string.Join(", ", errored.Take(3).Select(s => s.DatabaseName));
        var more = errored.Count > 3 ? $" and {errored.Count - 3} more" : string.Empty;
        var noun = errored.Count == 1 ? "database" : "databases";
        return $"These rows come from a Query Store in the ERROR state on the {noun} {named}{more}{DescribeObserved(observedUtc)}. " +
               "It stopped on an internal error, so its newest rows are old and nothing new is being recorded there. " +
               "Turn Query Store off and on again, or run sp_query_store_consistency_check. get_query_store_health shows the state.";
    }

    /// <summary>
    /// READ_WRITE is the only <c>actual_state_desc</c> that records new runtime statistics. OFF, READ_ONLY and ERROR each get their
    /// own sentence above because each has its own remedy. ALL_TRANSACTIONS and friends are capture modes, not states. An
    /// unrecognised value counts as collecting, so an unmet state cannot manufacture a precondition claim about a working server.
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
        var named = string.Join(", ", states.Take(3).Select(s => s.DatabaseName));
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
    /// #6932: the msdb objects a collector reads through a grant of its own, by collector (<c>SELECT</c> unless the entry says
    /// otherwise). An ordinary install does not give the monitoring login these. The objects are the ones
    /// <c>MonitoringGrantScript</c> grants in msdb, spelled the same way, and a test holds each pair against that script so the
    /// message cannot name a grant the script does not give.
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
    /// The sentence that names the grant a refused msdb collector needs (#6932), or empty for a collector that reads nothing in msdb
    /// through a grant. It says what to run, where, and that the next run uses it. The collector's own stored sentence stays the
    /// authority on which object was refused. This lists every object the collector reads, because a login missing one is often
    /// missing the others.
    /// </summary>
    internal static string MsdbGrantSentence(string collectorName)
    {
        if (!MsdbGrantsByCollector.TryGetValue(collectorName, out var grants))
        {
            return string.Empty;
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
