/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    private readonly PgLogHashKey? _logHashKey;

    private readonly Func<string?> _installId;

    /// <summary>
    /// This install's id (#4961), or null when the runner was built without one. The long-query session's name is made
    /// from it: the lifecycle names the session it creates and drops from it, and the read names the session it reads.
    /// </summary>
    internal string? InstallId => _installId();

    /// <summary>
    /// The name of this install's long-query completions session, or null when there is no install id to make it from
    /// (#4961). Null means no session exists to create, drop or read, and the caller says why as a fault.
    /// </summary>
    internal string? LongQuerySessionName() =>
        LongQueryCompletionsCollector.TryXeSessionNameFor(LongQueryCompletionsCollector.DarlingProduct, InstallId);

    /// <summary>The store's log-hash key this runner was given (#4004), null when the service could not load one. The
    /// hourly deadlock re-mask reads it here (#4012's review), the one instance every log-hashing run shares.</summary>
    internal PgLogHashKey? LogHashKey => _logHashKey;

    /* One ingestor for the process, so the per-file resume marker held in memory survives between cycles (#2538). A fresh
       instance each cycle would re-read the same tail forever. Each ingestor also saves its position to
       collect.collector_state after the rows it covers are stored and restores it before a server's first read (#4708). */
    private RdsPlanIngestor? _rdsPlans;

    /* A separate ingestor from _rdsPlans: RdsLogSource's resume marker is consumed per (instance, file) on every read, so
       sharing one would starve whichever of plan capture and deadlock ingestion runs second in a cycle. */
    private RdsDeadlockIngestor? _rdsDeadlocks;
    private RdsLogEventIngestor? _rdsLogEvents;

    /* Own ingestor for the same "one instance per transport" reason as the two above — see
       RdsCpuIngestor's own doc comment for why it does NOT need the marker-survival treatment
       _rdsPlans/_rdsDeadlocks get: its resume watermark lives in the store, not in this field. */
    private RdsCpuIngestor? _rdsCpu;
    private RdsInstanceEventsIngestor? _rdsEvents;
    private RdsWaitInsightsIngestor? _rdsWaits;

    /* One verifier for the four RDS readers: a server's endpoint verdict and its fresh login are made once per lifetime,
       not once per collector, and ForgetRdsVerdicts clears both when the server's definition changes. */
    private readonly RdsEndpointVerifier _rdsVerifier = new();

    /// <summary>The tests' way to hand the runner a verifier they can seed and count.</summary>
    internal RdsEndpointVerifier RdsVerifierForTests { init => _rdsVerifier = value; }

    /* #9522: one cache of AWS answers for the four RDS readers, handed to each. The readers of one cycle ask AWS the same
       things about the same instance seconds apart, so the first to ask calls AWS and the others read its answer. A reader
       gets another's download only when its own position is the one that download was made from. */
    private readonly RdsLookupCache _rdsLookups = new();

    /* #5452: the assumed-role credentials of every server that names its own AWS role, one session per (role, external ID)
       however many servers share it. Built beside the verifier and handed to the four RDS readers; the allow list it checks
       is AwsRoleAllowlist.Current, which the worker sets at start. A server with no role never touches it. */
    private readonly Targets.AwsRoleCredentialCache _awsRoles;

    /// <summary>Drops the assumed-role sessions that no enabled server names any more (#5452). Called after each reload of the server list.</summary>
    internal void RetainAwsRoles(IEnumerable<Targets.AwsRoleKey> liveKeys) => _awsRoles.Retain(liveKeys);

    /// <summary>The tests' way to hand the runner roles over a scripted STS (#13242).</summary>
    internal Targets.AwsRoleCredentialCache AwsRolesForTests { init => _awsRoles = value; }

    /// <summary>The role-credential cache the RDS readers use, for the tests (#5452).</summary>
    internal Targets.AwsRoleCredentialCache AwsRoles => _awsRoles;

    /// <summary>Forgets the endpoint verdicts and the fresh login held for <paramref name="serverId"/>: its definition changed.</summary>
    internal void ForgetRdsVerdicts(int serverId) => _rdsVerifier.ClearServer(serverId);

    /// <summary>
    /// #4708: where an RDS log ingestor keeps its positions across a restart: <c>collect.collector_state</c>, under the
    /// collector <paramref name="collectorName"/> and the keys <see cref="PgServerLogTail.ResumeStateKeys"/> declares.
    /// </summary>
    internal RdsResumeStore RdsResumeStoreFor(string collectorName)
        => new(collectorName, GetCollectorStateAsync, SaveCollectorStateAsync);

    /* #5003: the four accessors below publish an RDS ingestor once, however many targets' first runs reach them together.
       A plain ??= lets each of those runs build an ingestor and keep its own, and the ingestor holds the positions and
       carries the other run was using. EnsureInitialized publishes with a compare-exchange, so a run that loses the race
       builds an ingestor it throws away and every caller gets the one that was published. */

    /// <summary>The one plan ingestor of this runner, built the first time a target needs it.</summary>
    internal RdsPlanIngestor PublishedRdsPlanIngestor()
        => LazyInitializer.EnsureInitialized(
            ref _rdsPlans,
            () => new RdsPlanIngestor(_postgres, logger: _logger, resume: RdsResumeStoreFor(PgPlanCaptureCollector.Instance.Name), verifier: _rdsVerifier, lookups: _rdsLookups, roles: _awsRoles));

    /// <summary>#8982: hands this runner the plan ingestor <see cref="PublishedRdsPlanIngestor"/> returns, so a test can see whether a run reached it.</summary>
    internal void UseRdsPlanIngestorForTests(RdsPlanIngestor ingestor) => Volatile.Write(ref _rdsPlans, ingestor);

    /// <summary>The one deadlock ingestor of this runner, built the first time a target needs it.</summary>
    internal RdsDeadlockIngestor PublishedRdsDeadlockIngestor()
        => LazyInitializer.EnsureInitialized(
            ref _rdsDeadlocks,
            () => new RdsDeadlockIngestor(_postgres, logger: _logger, resume: RdsResumeStoreFor(PgDeadlocksCollector.Instance.Name), verifier: _rdsVerifier, lookups: _rdsLookups, roles: _awsRoles));

    /// <summary>The one log-event ingestor of this runner, built the first time a target needs it with the store's
    /// log-hash key <paramref name="logHashKey"/>.</summary>
    internal RdsLogEventIngestor PublishedRdsLogEventIngestor(PgLogHashKey logHashKey)
        => LazyInitializer.EnsureInitialized(
            ref _rdsLogEvents,
            () => new RdsLogEventIngestor(_postgres, logHashKey, logger: _logger, resume: RdsResumeStoreFor(PgLogEventsCollector.Instance.Name), verifier: _rdsVerifier, lookups: _rdsLookups, roles: _awsRoles));

    /// <summary>#12603: hands this runner the deadlock ingestor <see cref="PublishedRdsDeadlockIngestor"/> returns, so a test can run <see cref="IngestRdsDeadlocksAsync"/> over a scripted RDS client.</summary>
    internal void UseRdsDeadlockIngestorForTests(RdsDeadlockIngestor ingestor) => Volatile.Write(ref _rdsDeadlocks, ingestor);

    /// <summary>#12603: hands this runner the log-event ingestor <see cref="PublishedRdsLogEventIngestor"/> returns, so a test can run <see cref="IngestRdsLogEventsAsync"/> over a scripted RDS client.</summary>
    internal void UseRdsLogEventIngestorForTests(RdsLogEventIngestor ingestor) => Volatile.Write(ref _rdsLogEvents, ingestor);

    /// <summary>#12603: when set, the RDS routes take their <c>log_timezone</c> and <c>log_destination</c> answers from here and open no connection to the target, so a test can run a csvlog route with no target to read.</summary>
    internal (bool TimezoneIsUtc, bool UsesCsvlog)? TargetLogSettingsForTests { get; set; }

    /// <summary>The zone check that goes with <see cref="TargetLogSettingsForTests"/>.</summary>
    internal PgLogZoneCheck? LogZoneCheckForTests { get; set; }

    /// <summary>The one CPU ingestor of this runner, built the first time a target needs it.</summary>
    internal RdsCpuIngestor PublishedRdsCpuIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsCpu, () => new RdsCpuIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, lookups: _rdsLookups, roles: _awsRoles));

    /// <summary>#11768: hands this runner the CPU ingestor <see cref="PublishedRdsCpuIngestor"/> returns, so a test can run
    /// <see cref="IngestPgCpuAsync"/> against stub AWS clients.</summary>
    internal void UseRdsCpuIngestorForTests(RdsCpuIngestor ingestor) => Volatile.Write(ref _rdsCpu, ingestor);

    internal RdsInstanceEventsIngestor PublishedRdsEventsIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsEvents, () => new RdsInstanceEventsIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, roles: _awsRoles));

    /// <summary>#12056: hands this runner the events ingestor <see cref="PublishedRdsEventsIngestor"/> returns, so a test can run the worker's dispatch over a fake RDS client.</summary>
    internal void UseRdsEventsIngestorForTests(RdsInstanceEventsIngestor ingestor) => Volatile.Write(ref _rdsEvents, ingestor);

    /// <summary>#12055: the Performance Insights waits ingestor, built once and sharing the verifier, the lookups and the roles of the other RDS readers.</summary>
    internal RdsWaitInsightsIngestor PublishedRdsWaitsIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsWaits, () => new RdsWaitInsightsIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, lookups: _rdsLookups, roles: _awsRoles));

    /// <summary>#12055: hands this runner the waits ingestor <see cref="PublishedRdsWaitsIngestor"/> returns, so a test can run the worker's dispatch over a fake Performance Insights client.</summary>
    internal void UseRdsWaitsIngestorForTests(RdsWaitInsightsIngestor ingestor) => Volatile.Write(ref _rdsWaits, ingestor);

    /// <summary>
    /// <paramref name="result"/> with <see cref="PgServerLogTail.ForeignZoneLinesNote"/> merged into its host note when the
    /// run recorded <see cref="PgServerLogTail.ForeignZoneLinesMeasurement"/> (#4046). Merged into the host note because the
    /// composed <see cref="CollectorRunResult.Note"/> would lose the count.
    /// </summary>
    internal static CollectorRunResult WithForeignZoneLinesNote(CollectorRunResult result)
    {
        ArgumentNullException.ThrowIfNull(result);

        return result.Measurements.Any(m =>
                string.Equals(m.Label, PgServerLogTail.ForeignZoneLinesMeasurement, StringComparison.Ordinal) && m.Value > 0)
            ? result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, PgServerLogTail.ForeignZoneLinesNote) }
            : result;
    }

    /// <summary>The sentence beside <see cref="PgServerLogTail.ResumeFileMissingMeasurement"/> on the RDS route (#4708):
    /// the self-hosted sentence names <c>log_directory</c> and a 4 MB read, neither of which exists there.</summary>
    internal const string RdsLogResumeLostNote =
        "The RDS log file this collector had read up to is no longer listed, so this read fell back to the newest "
        + "file's last 10,000 lines and whatever the old file received after the previous read was not collected";

    /// <summary>The sentence beside <see cref="PgServerLogTail.FilesSkippedByRotationMeasurement"/> on the RDS route (#4708).</summary>
    internal const string RdsLogFilesSkippedNote =
        "More than one RDS log rotation happened between two reads: this read finished the file the previous read stopped "
        + "in and read the newest one, and log_files_skipped_by_rotation counts the files between them that no read "
        + "opened";

    /// <summary>
    /// <paramref name="result"/> with the resume notes of the stderr log tail merged into its host note for each resume
    /// measurement the run recorded above zero (#4699). <paramref name="managedRoute"/> is true for an Aurora or RDS target,
    /// whose log comes through the AWS API and gets its own sentences (#4708).
    /// </summary>
    internal static CollectorRunResult WithLogResumeNotes(CollectorRunResult result, bool managedRoute = false)
    {
        ArgumentNullException.ThrowIfNull(result);

        var hostNote = result.HostNote;

        foreach (var (label, note) in new[]
        {
            (PgServerLogTail.ResumeFileMissingMeasurement, managedRoute ? RdsLogResumeLostNote : PgServerLogTail.LogResumeLostNote),
            (PgServerLogTail.ResumeFileRecycledMeasurement, PgServerLogTail.LogResumeLostNote),
            (PgServerLogTail.FilesSkippedByRotationMeasurement, managedRoute ? RdsLogFilesSkippedNote : PgServerLogTail.LogFilesSkippedNote),
            (PgServerLogTail.BytesSkippedMeasurement, PgServerLogTail.LogBytesSkippedNote),
            (PgServerLogTail.MatchesLimitedMeasurement, PgServerLogTail.LogMatchesLimitedNote),
            (PgPlanCaptureCollector.UnreadablePlanMeasurement, PgPlanCaptureCollector.UnreadablePlanNote),
        })
        {
            if (result.Measurements.Any(m => string.Equals(m.Label, label, StringComparison.Ordinal) && m.Value > 0))
            {
                hostNote = EnumeratedCollectorDriver.MergeNotes(hostNote, note);
            }
        }

        return ReferenceEquals(hostNote, result.HostNote) ? result : result with { HostNote = hostNote };
    }

    /// <summary>
    /// <paramref name="result"/> with <see cref="PgPlanCaptureCollector.ForgedCaptureNote"/> merged into its host note when
    /// the run recorded <see cref="PgPlanCaptureCollector.ForgedCaptureMeasurement"/> (#4058 L1).
    /// </summary>
    internal static CollectorRunResult WithForgedCaptureNote(CollectorRunResult result)
    {
        ArgumentNullException.ThrowIfNull(result);

        return result.Measurements.Any(m =>
                string.Equals(m.Label, PgPlanCaptureCollector.ForgedCaptureMeasurement, StringComparison.Ordinal) && m.Value > 0)
            ? result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, PgPlanCaptureCollector.ForgedCaptureNote) }
            : result;
    }

    /// <summary>
    /// <paramref name="result"/> with <see cref="PgCronJobRunsCollector.JobsHiddenNote"/> merged into its host note when
    /// the run recorded <see cref="PgCronJobRunsCollector.JobsHiddenMeasurement"/> (#13217).
    /// </summary>
    internal static CollectorRunResult WithCronJobsHiddenNote(CollectorRunResult result)
    {
        ArgumentNullException.ThrowIfNull(result);

        return result.Measurements.Any(m =>
                string.Equals(m.Label, PgCronJobRunsCollector.JobsHiddenMeasurement, StringComparison.Ordinal) && m.Value > 0)
            ? result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, PgCronJobRunsCollector.JobsHiddenNote) }
            : result;
    }

    /// <summary>
    /// <paramref name="result"/> with <see cref="PgDeadlocksCollector.RaiseShapedDeadlocksSkippedNote"/> merged into its
    /// host note when the run recorded <see cref="PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement"/> (#4058 item 1).
    /// </summary>
    internal static CollectorRunResult WithRaiseShapedDeadlocksSkippedNote(CollectorRunResult result)
    {
        ArgumentNullException.ThrowIfNull(result);

        return result.Measurements.Any(m =>
                string.Equals(m.Label, PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement, StringComparison.Ordinal) && m.Value > 0)
            ? result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, PgDeadlocksCollector.RaiseShapedDeadlocksSkippedNote) }
            : result;
    }

    /// <summary>
    /// <paramref name="result"/> with <see cref="PgReadBinaryFileAdvisory.Sentence"/> in its host note when
    /// <paramref name="server"/> is on the text route and not noted within <see cref="PgReadBinaryFileAdvisory.NoteInterval"/>
    /// (#4046). The caller gates this to <c>pg_log_events</c>. Reads the cache, never probes. Managed targets and databases that
    /// are neither UTF8 nor SQL_ASCII are never cached, so it never fires for them (#4051).
    /// </summary>
    internal static CollectorRunResult WithReadBinaryFileAdvisoryNote(CollectorRunResult result, ServerRuntime server)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(server);

        var targetKey = ReadBinaryFileCacheKey(server);

        return PgReadBinaryFileCapability.TryGetCachedVerdict(targetKey, out var granted)
            && !granted
            && PgReadBinaryFileAdvisory.ShouldNote(targetKey)
            ? result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, PgReadBinaryFileAdvisory.Sentence) }
            : result;
    }

    /// <summary>
    /// Plan capture for Aurora and RDS, where the log is only reachable through the AWS API (#2538). Reported as a normal
    /// <see cref="CollectorRunResult"/> (same <c>collection_log</c> row, rows-collected number and health surface), so an
    /// operator need not know which route a target used to read its collection history.
    /// </summary>
    public async Task<CollectorRunResult> IngestRdsPlansAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        /* #8982: a target whose newest readiness row says auto_explain is not loaded has no plan in its log to
           find. Stand down with the readiness remedy instead of downloading the log for nothing and reporting
           "no new plans", which reads as healthy and quiet. Checked before the target's log_destination read
           too, so a stand-down run opens neither the target nor the AWS log API. */
        var started = Stopwatch.GetTimestamp();

        var notLoaded = await AutoExplainNotLoadedReasonAsync(server.ServerId, cancellationToken);

        /* #9523: the readiness read is a store read, so it is storage time like the ingestor's own store calls. */
        var readinessMs = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;

        if (notLoaded is not null)
        {
            throw new PgPlanCapturePreconditionException(notLoaded);
        }

        var rdsPlans = PublishedRdsPlanIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        /* #4053 part c3: the same target-configuration read IngestRdsDeadlocksAsync and IngestRdsLogEventsAsync
           make, for the same reason — this ingestor reaches the log through the AWS API, not SQL, so it
           carries no target connection of its own to probe with. */
        var (pgLogUsesCsvlog, _) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken);

        var outcome = await rdsPlans.IngestAsync(
            server.ServerId, server.StorageName, host, pgLogUsesCsvlog, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases(
            (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, readinessMs + outcome.StoreMs);

        var measurements = MeasurementsFor(server, foreignZoneLines: 0, outcome.CsvRecordsDiscarded,
            outcome.ForgedCaptures, filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing,
            csvDiscards: outcome.CsvDiscards, unreadablePlans: outcome.UnreadablePlans);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsPlanLogNotReachedNote, RdsPlanLogEmptyNote));
    }

    /// <summary>
    /// Books an AWS-API collector run (#9523): <paramref name="storeMs"/> is <c>storage_duration_ms</c> and the rest of
    /// <paramref name="runMs"/> (target reads, AWS calls, parse) is <c>sql_duration_ms</c>, so a slow AWS does not look like a
    /// slow store. Clamped because the two come from separate clocks.
    /// </summary>
    internal static (long SqlMs, long StorageMs) RdsRunPhases(long runMs, long storeMs)
    {
        var run = Math.Max(0, runMs);
        var storage = Math.Clamp(storeMs, 0, run);

        return (run - storage, storage);
    }

    /// <summary>
    /// #8982: how far back the newest <c>library_loaded</c> readiness row may be and still decide a plan-capture run. An
    /// older row means readiness stopped running for this target, and a stale verdict must not keep plan capture off. Matches
    /// <c>PgTargetFactCollector.PlanStateLookbackDays</c>.
    /// </summary>
    internal static readonly TimeSpan AutoExplainReadinessLookback = TimeSpan.FromDays(2);

    /* #8982: the newest library_loaded row inside the lookback, whatever its value. The value is judged in C#
       after the pick, so a newest row with a NULL is_satisfied is "unknown" and is never skipped past to an
       older FALSE. */
    private const string AutoExplainReadinessSql = @"
SELECT is_satisfied, observed, detail, collection_time
FROM pg_plan_capture_readiness
WHERE server_id = $1
AND   facet = 'library_loaded'
AND   collection_time >= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #8982: the stand-down sentence for <c>pg_plan_capture</c> when the newest <c>library_loaded</c> readiness row (inside
    /// <see cref="AutoExplainReadinessLookback"/>) says <c>auto_explain</c> is NOT loaded, or null to run. Null for no row, a
    /// NULL verdict (unknown, not false), a TRUE verdict, and a failed store read, as <see cref="GetCollectorStateAsync"/>
    /// does. Not cached.
    /// </summary>
    internal async Task<string?> AutoExplainNotLoadedReasonAsync(int serverId, CancellationToken cancellationToken, string logName = "RDS log")
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            using var command = new NpgsqlCommand(AutoExplainReadinessSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            /* Unspecified at the bind: collection_time is a naive UTC timestamp, and a Utc kind would be inferred as
               timestamptz and compared at the store session's TimeZone. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow - AutoExplainReadinessLookback, DateTimeKind.Unspecified));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.GetBoolean(0))
            {
                return null;
            }

            var observed = reader.IsDBNull(1) ? null : reader.GetString(1);
            var detail = reader.IsDBNull(2) ? null : reader.GetString(2);
            var checkedAt = reader.GetDateTime(3);

            return AutoExplainNotLoadedSentence(observed, detail, checkedAt, logName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "Reading plan-capture readiness for server {ServerId} failed; pg_plan_capture runs as before", serverId);
            return null;
        }
    }

    /// <summary>#8982: the stored stand-down sentence: what readiness saw, its remedy, and when capture resumes.</summary>
    internal static string AutoExplainNotLoadedSentence(string? observed, string? detail, DateTime checkedAtUtc, string logName = "RDS log")
    {
        var sb = new StringBuilder();
        sb.Append("auto_explain is not loaded on this target, so its server log holds no plan to capture. ");
        sb.Append("The plan-capture readiness check (facet library_loaded, ");
        sb.Append(checkedAtUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture));
        sb.Append(" UTC) read shared_preload_libraries as '");
        sb.Append(string.IsNullOrEmpty(observed) ? "(empty)" : observed);
        sb.Append("'. ");
        if (!string.IsNullOrWhiteSpace(detail))
        {
            sb.Append(detail.Trim());
            if (!detail.TrimEnd().EndsWith('.'))
            {
                sb.Append('.');
            }

            sb.Append(' ');
        }

        sb.Append("The ").Append(logName).Append(" was not downloaded this run. Plan capture resumes on the first run after the readiness ");
        sb.Append("check sees auto_explain loaded. This is a setup step, not 'no new plans'.");
        return sb.ToString();
    }

    /// <summary>
    /// Deadlock capture for Aurora and RDS, where the log is only reachable through the AWS API: a managed target has no
    /// filesystem for the <c>pg_read_file</c> route. Mirrors <see cref="IngestRdsPlansAsync"/>, including how the run is
    /// booked (<see cref="RdsRunPhases"/>).
    /// </summary>
    public async Task<CollectorRunResult> IngestRdsDeadlocksAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var rdsDeadlocks = PublishedRdsDeadlockIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        /* #9523: started before the two target reads below, so their time is in the run and is booked as the fetch. */
        var started = Stopwatch.GetTimestamp();

        /* #4046 part 1b: read on the target's own connection each cycle, since a sighup setting takes
           effect with no reconnect and #3604-style connect-time caching would miss that. */
        var (logTimezoneIsUtc, zoneCheck) = await TryReadLogTimezoneAsync(server, cancellationToken);

        /* #4053 part c2: the same target-configuration read IngestRdsLogEventsAsync makes, for the same
           reason — this ingestor reaches the log through the AWS API, not SQL, so it carries no target
           connection of its own to probe with. */
        var (pgLogUsesCsvlog, _) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken);

        var outcome = await rdsDeadlocks.IngestAsync(
            server.ServerId, server.StorageName, host, logTimezoneIsUtc, pgLogUsesCsvlog, server.ConnectionString, server.Config.AwsRoleKey, zoneCheck,
            cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        var measurements = MeasurementsFor(
            server, outcome.ForeignZoneLines, outcome.CsvRecordsDiscarded, raiseShapedSkipped: outcome.RaiseShapedSkipped,
            filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing, csvDiscards: outcome.CsvDiscards);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsDeadlockLogNotReachedNote, RdsDeadlockLogEmptyNote));
    }

    /// <summary>
    /// #4046 part 1b: the managed route's read of <c>log_timezone</c> over a throwaway connection to the target, since the
    /// RDS ingestors reach the log through the AWS API and carry no connection. False when the setting cannot be read, as
    /// <see cref="PgServerLogTail.LogTimezoneIsUtc"/> does.
    /// </summary>
    private async Task<(bool IsUtc, PgLogZoneCheck? ZoneCheck)> TryReadLogTimezoneAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        if (TargetLogSettingsForTests is { } fixedSettings)
        {
            return (fixedSettings.TimezoneIsUtc, LogZoneCheckForTests);
        }

        try
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
            var setting = await ReadLogTimezoneSettingAsync(connection, cancellationToken);
            var isUtc = PgDeadlockLogParser.IsUtcLogTimezoneSetting(setting);

            /* A read that works again resets the throttle below, so the next failure warns at once. */
            _logTimezoneReadWarnedUtc.TryRemove(server.ServerId, out _);

            /* #6866: a setting that is not UTC may be a named local zone. The managed route has no connection of its
               own to ask on while it parses (the log text came from the AWS API), so the check opens one when it
               has stamps to prove, the same way the read above does. */
            return (isUtc, isUtc || string.IsNullOrWhiteSpace(setting)
                ? null
                : new PgLogZoneCheck(setting!, CreatePgLogZoneResolver(server)));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Warning, not Debug: a read that fails every cycle turns part 1b off for this target, and at Debug
               that went unseen while every call failed (#4051 review H1). At most once an hour per server,
               though, with Debug in between (#4051 round-2 review, L-2). */
            _logger?.Log(LogTimezoneReadFailureLevel(_logTimezoneReadWarnedUtc, server.ServerId, DateTime.UtcNow), ex,
                "Could not read log_timezone for '{Server}' (#4046 part 1b) — a foreign-zone "
                + "line this cycle is refused as before.", server.Config.DisplayName);
            return (false, null);
        }
    }

    /// <summary>How long a server's failed <c>log_timezone</c> reads stay at Debug after one logs at Warning.</summary>
    internal static readonly TimeSpan LogTimezoneReadWarningInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// #4051: the level for a failed <c>log_timezone</c> read on <paramref name="serverId"/>. Warning for the first failure
    /// and again once <see cref="LogTimezoneReadWarningInterval"/> has passed, Debug in between, so a read that fails every
    /// cycle stays visible without a stack trace each time. The Warning is recorded on the same call that returns it.
    /// </summary>
    internal static LogLevel LogTimezoneReadFailureLevel(
        ConcurrentDictionary<int, DateTime> warnedUtc, int serverId, DateTime nowUtc)
    {
        ArgumentNullException.ThrowIfNull(warnedUtc);

        /* #4732: a stamp ahead of the clock (it stepped back since the Warning) is replaced by this reading. */
        if (LastFiredStamp.TryGet(warnedUtc, serverId, nowUtc, out var last) && nowUtc - last < LogTimezoneReadWarningInterval)
        {
            return LogLevel.Debug;
        }

        warnedUtc[serverId] = nowUtc;
        return LogLevel.Warning;
    }

    /// <summary>
    /// #4046 part 1b: the managed route's <c>log_timezone</c> read as a whole statement.
    /// <see cref="PgServerLogTail.LogTimezoneSql"/> is an expression the self-hosted readers select beside the tail, so on
    /// its own it needs the SELECT, or every call fails with 42601 (#4051).
    /// </summary>
    internal const string LogTimezoneReadSql = "SELECT " + PgServerLogTail.LogTimezoneSql;

    /// <summary>
    /// Whether the target's <c>log_timezone</c> renders UTC, read on <paramref name="connection"/>, which must
    /// already be open. Its own method so a live test can run the exact statement the managed route sends.
    /// </summary>
    internal static async Task<bool> ReadLogTimezoneIsUtcAsync(DbConnection connection, CancellationToken cancellationToken) =>
        PgDeadlockLogParser.IsUtcLogTimezoneSetting(await ReadLogTimezoneSettingAsync(connection, cancellationToken));

    /// <summary>The target's <c>log_timezone</c> as written, read on <paramref name="connection"/> (open), or null.</summary>
    internal static async Task<string?> ReadLogTimezoneSettingAsync(DbConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        using var command = connection.CreateCommand();
        command.CommandTimeout = 10;
        command.CommandText = PerformanceMonitor.Collectors.PgOwnStatement.Mark(LogTimezoneReadSql);
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>
    /// How a log reader proves the time of lines stamped in a named local zone (#6866): a connection of its own, because the
    /// log read holds the main one open while it parses, running <see cref="PgLogNamedZone"/>'s one batched statement with
    /// the log tail's command timeout (<see cref="CommandTimeoutSeconds"/>).
    /// </summary>
    internal static PgLogZoneResolver CreatePgLogZoneResolver(ServerRuntime server) =>
        async (setting, pairs, cancellationToken) =>
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
            return await PgLogNamedZone.ResolveAsync(connection, setting, pairs, CommandTimeoutSeconds, cancellationToken);
        };

    /// <summary>#4046 part 1b: the managed route's foreign-zone count, on a throwaway context so the RDS ingest
    /// path can report it the same way <see cref="PgServerLogTail.MeasureForeignZoneLines"/> does for the
    /// self-hosted collectors.</summary>
    internal IReadOnlyList<CollectorMeasurement> MeasurementsFor(
        ServerRuntime server, int foreignZoneLines, int csvRecordsDiscarded = 0, int forgedCaptures = 0,
        int raiseShapedSkipped = 0, int filesSkipped = 0, bool resumeFileMissing = false, int slowStatementsDropped = 0,
        CsvDiscardCounts csvDiscards = default, int unreadablePlans = 0)
    {
        if (foreignZoneLines <= 0 && csvRecordsDiscarded <= 0 && forgedCaptures <= 0 && raiseShapedSkipped <= 0
            && filesSkipped <= 0 && !resumeFileMissing && slowStatementsDropped <= 0 && csvDiscards.Total <= 0
            && unreadablePlans <= 0)
        {
            return CollectorContext.NoMeasurements;
        }

        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = DateTime.UtcNow,
            Deltas = _deltas,
        };
        PgServerLogTail.MeasureForeignZoneLines(context, foreignZoneLines);

        /* #4053 part c1: the csvlog route's own discard count, same measurement label the self-hosted
           PgLogEventsCollector.ReadAsync records for its own csvlog route (CsvRecordsDiscardedMeasurement),
           reported only when > 0, following that method's exact pattern. */
        if (csvRecordsDiscarded > 0)
        {
            context.Measure(PgLogEventsCollector.CsvRecordsDiscardedMeasurement, csvRecordsDiscarded);
        }

        MeasureCsvDiscardCauses(context, csvDiscards);

        /* #4053 part c3: the RDS plan ingestor's forged-capture count, under the label the self-hosted collector records.
           DarlingWorker's WithForgedCaptureNote reads that label off any collector's measurements, so this attaches the
           sentence to the managed route's row. */
        if (forgedCaptures > 0)
        {
            context.Measure(PgPlanCaptureCollector.ForgedCaptureMeasurement, forgedCaptures);
        }

        if (unreadablePlans > 0)
        {
            context.Measure(PgPlanCaptureCollector.UnreadablePlanMeasurement, unreadablePlans);
        }

        /* #4058 item 1: the RDS deadlock ingestor's own RAISE-shaped skip count, same measurement label the
           self-hosted PgDeadlocksCollector.ReadCsvRow records for its own csvlog route
           (RaiseShapedDeadlocksSkippedMeasurement), reported only when > 0. */
        if (raiseShapedSkipped > 0)
        {
            context.Measure(PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement, raiseShapedSkipped);
        }

        MeasureRdsLogResume(context, filesSkipped, resumeFileMissing);

        /* #12049: the log-event ingestor's slow-statement rows left out under PgSlowStatementCap, the label the self-hosted
           PgLogEventsCollector.ReadAsync records, reported only when > 0. */
        if (slowStatementsDropped > 0)
        {
            context.Measure(PgLogEventsCollector.SlowStatementsDroppedMeasurement, slowStatementsDropped);
        }

        return context.Measurements;
    }

    /// <summary>Records that failed the csvlog shape check (#12603). The five per-cause counts sit beside the unchanged
    /// <c>csv_records_discarded</c> total, each written only when it fired.</summary>
    internal const string CsvDiscardShapeMeasurement = "csv_discard_shape";

    /// <summary>Records cut at the head of a read that began inside a record (#12603), a cut end still held at a rotation included.</summary>
    internal const string CsvDiscardHeadFragmentMeasurement = "csv_discard_head_fragment";

    /// <summary>Carried unfinished records dropped for passing the carry bound (#12603).</summary>
    internal const string CsvDiscardCarryBoundMeasurement = "csv_discard_carry_bound";

    /// <summary>Portions RDS cut at its size limit and ended with its truncation notice (#12603).</summary>
    internal const string CsvDiscardTruncationNoticeMeasurement = "csv_discard_truncation_notice";

    /// <summary>Any other carried unfinished record dropped when its file rotated away (#12603).</summary>
    internal const string CsvDiscardRotationMeasurement = "csv_discard_rotation";

    internal static void MeasureCsvDiscardCauses(CollectorContext context, CsvDiscardCounts discards)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (discards.ShapeRejected > 0)
        {
            context.Measure(CsvDiscardShapeMeasurement, discards.ShapeRejected);
        }

        if (discards.HeadFragment > 0)
        {
            context.Measure(CsvDiscardHeadFragmentMeasurement, discards.HeadFragment);
        }

        if (discards.CarryOverBound > 0)
        {
            context.Measure(CsvDiscardCarryBoundMeasurement, discards.CarryOverBound);
        }

        if (discards.TruncationNotice > 0)
        {
            context.Measure(CsvDiscardTruncationNoticeMeasurement, discards.TruncationNotice);
        }

        if (discards.RotationDrop > 0)
        {
            context.Measure(CsvDiscardRotationMeasurement, discards.RotationDrop);
        }
    }

    /// <summary>
    /// #4708: the managed route's log-resume disclosures, under the labels the self-hosted tail records
    /// (<see cref="PgServerLogTail.FilesSkippedByRotationMeasurement"/> and
    /// <see cref="PgServerLogTail.ResumeFileMissingMeasurement"/>), each only when it happened.
    /// </summary>
    internal static void MeasureRdsLogResume(CollectorContext context, int filesSkipped, bool resumeFileMissing)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (filesSkipped > 0)
        {
            context.Measure(PgServerLogTail.FilesSkippedByRotationMeasurement, filesSkipped);
        }

        if (resumeFileMissing)
        {
            context.Measure(PgServerLogTail.ResumeFileMissingMeasurement, 1);
        }
    }

    /// <summary>
    /// Classified log events for Aurora and RDS Postgres, read from the RDS log API (#3601), where the <c>pg_read_file</c>
    /// route cannot run. Same outcome vocabulary and note pair as <see cref="IngestRdsDeadlocksAsync"/>, and the same
    /// classifier as the self-hosted collector, so both transports store identical rows for identical text.
    /// </summary>
    public async Task<CollectorRunResult> IngestRdsLogEventsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        /* #4004: no key, no hashing - the same refusal the pg_read_file route's BuildQuery makes. */
        var logHashKey = _logHashKey ?? throw new InvalidOperationException(PgLogHashKey.UnavailableMessage);
        var rdsLogEvents = PublishedRdsLogEventIngestor(logHashKey);

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        /* #9523: started before the two target reads below, so their time is in the run and is booked as the fetch. */
        var started = Stopwatch.GetTimestamp();

        /* #4046 part 1b: see IngestRdsDeadlocksAsync's TryReadLogTimezoneIsUtcAsync call for why this reads
           the target fresh each cycle rather than caching it at connect. */
        var (logTimezoneIsUtc, zoneCheck) = await TryReadLogTimezoneAsync(server, cancellationToken);

        /* #4053 part c1: the same target-configuration read the self-hosted route makes through
           ResolvePgReadBinaryFileGrantAsync, on a throwaway connection since this ingestor carries none. PgLogFormatCapability
           caches it for an hour, keyed as ReadBinaryFileCacheKey does. */
        /* #12075: the same read also answers the target's log_error_verbosity, which the stderr route reads its SQLSTATE
           fronts by. */
        var (pgLogUsesCsvlog, logErrorVerbosity) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken, readErrorVerbosity: true);

        var outcome = await rdsLogEvents.IngestAsync(
            server.ServerId, server.StorageName, host, logTimezoneIsUtc, pgLogUsesCsvlog, server.ConnectionString, server.Config.AwsRoleKey, zoneCheck,
            logErrorVerbosity, pgLogUsesCsvlog ? null : await StoredLogLinePrefixAsync(server.ServerId, cancellationToken), cancellationToken);

        /* #12078: entries read in the other format than the setting names make the next cycle ask the target again. */
        ForgetPgLogErrorVerbosityIfReread(outcome.ErrorVerbosityReread, server);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        var measurements = MeasurementsFor(server, outcome.ForeignZoneLines, outcome.CsvRecordsDiscarded,
            filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing,
            slowStatementsDropped: outcome.SlowStatementsDropped, csvDiscards: outcome.CsvDiscards);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsLogEventsNotReachedNote, RdsLogEventsEmptyNote));
    }

    private const string StoredLogLinePrefixSql = @"
SELECT c.setting
FROM collect.pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time = (SELECT max(x.collection_time) FROM collect.pg_server_config AS x WHERE x.server_id = $1)
AND   c.name = 'log_line_prefix'
AND   c.database_name IS NULL
AND   c.role_name IS NULL
LIMIT 1";

    /// <summary>#12817: the <c>log_line_prefix</c> in the target's newest stored settings, or null when none is stored or the read fails.</summary>
    private async Task<string?> StoredLogLinePrefixAsync(int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            using var command = new NpgsqlCommand(StoredLogLinePrefixSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            return await command.ExecuteScalarAsync(cancellationToken) as string;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "Reading the stored log_line_prefix for server {ServerId} failed; the RDS default is used", serverId);
            return null;
        }
    }

    /// <summary>
    /// #4053: whether this target's <c>log_destination</c> includes <c>csvlog</c>, over a throwaway connection.
    /// <para>A failed probe returns the last good verdict, not false: flipping a csvlog target on a blip would re-store rows
    /// the csvlog route already committed. Logging is Warning then Debug (#4051).</para>
    /// </summary>
    /// <param name="readErrorVerbosity">#12075: also read <c>log_error_verbosity</c> on this connection unless the answer is
    /// csvlog (#12078). A read that fails or is not asked for is <see cref="PgLogErrorVerbosity.Unknown"/> and never changes
    /// the csvlog answer. When the probe fails, a stderr answer keeps the cached setting.</param>
    private async Task<(bool UsesCsvlog, PgLogErrorVerbosity ErrorVerbosity)> TryReadPgLogUsesCsvlogAsync(
        ServerRuntime server, CancellationToken cancellationToken, bool readErrorVerbosity = false)
    {
        if (TargetLogSettingsForTests is { } fixedSettings)
        {
            return (fixedSettings.UsesCsvlog, PgLogErrorVerbosity.Unknown);
        }

        try
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
            var usesCsvlog = await PgLogFormatCapability.IsCsvlogEnabledAsync(
                connection, ReadBinaryFileCacheKey(server), cancellationToken);

            /* #12078: a csvlog route reads no stderr text, so nothing reads the verbosity there. Azure writes its one text format also when
               log_destination is csvlog (#13238). */
            var errorVerbosity = readErrorVerbosity && (!usesCsvlog || server.Target.IsAzurePostgres)
                ? await PgLogFormatCapability.ErrorVerbosityAsync(connection, ReadBinaryFileCacheKey(server), cancellationToken)
                : PgLogErrorVerbosity.Unknown;

            /* A read that works again resets the throttle below, so the next failure warns at once. */
            _pgLogUsesCsvlogReadWarnedUtc.TryRemove(server.ServerId, out _);

            /* #4053 review round 1 (item 5): recorded on every SUCCESSFUL probe, so the catch below always
               has this cycle's predecessor to fall back to — not just the last time the probe happened to
               fail. */
            _lastPgLogUsesCsvlogVerdict[server.ServerId] = usesCsvlog;
            return (usesCsvlog, errorVerbosity);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.Log(LogTimezoneReadFailureLevel(_pgLogUsesCsvlogReadWarnedUtc, server.ServerId, DateTime.UtcNow), ex,
                "Could not read log_destination for '{Server}' (#4053 part c1) — every RDS csvlog-aware "
                + "route reads the {Fallback} file this cycle, its last known-good verdict.", server.Config.DisplayName,
                _lastPgLogUsesCsvlogVerdict.TryGetValue(server.ServerId, out var lastGood) && lastGood ? "csv" : "stderr");

            /* #4053: the last good verdict for this server, so a connection or probe failure cannot flip a known-csvlog target
               to the stderr route and re-store rows already committed. A target never probed successfully falls back to false. */
            if (_lastPgLogUsesCsvlogVerdict.TryGetValue(server.ServerId, out var fallback))
            {
                return (fallback, PgLogErrorVerbosityWhenTheProbeFails(readErrorVerbosity, fallback, server));
            }
            return (false, PgLogErrorVerbosityWhenTheProbeFails(readErrorVerbosity, false, server));
        }
    }

    /* #12337 security review: no redirect is followed (neither Azure nor Google legitimately redirects a metrics read) and the answer is capped
       at MaxResponseBytes. DarlingCloudIdentityProbe caps at 257 bytes, far under a metrics answer, so this cap is 4 MiB. */
    private static readonly System.Net.Http.HttpClient CloudMetricsHttp = new(new System.Net.Http.SocketsHttpHandler { AllowAutoRedirect = false })
    {
        Timeout = Targets.AzureMonitorClient.RequestTimeout,
        MaxResponseContentBufferSize = Targets.AzureMonitorClient.MaxResponseBytes,
    };

    /* #13228: a page of query plans is far larger than a metrics answer, so the log reads have a client with a higher cap. */
    internal static readonly System.Net.Http.HttpClient CloudLogsHttp = new(new System.Net.Http.SocketsHttpHandler { AllowAutoRedirect = false })
    {
        Timeout = Targets.GoogleCloudClient.RequestTimeout,
        MaxResponseContentBufferSize = 48 * 1024 * 1024,
    };

    private Targets.AzureMonitorCpuIngestor? _azureCpu;

    internal Targets.AzureMonitorCpuIngestor PublishedAzureCpuIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureCpu, () => new Targets.AzureMonitorCpuIngestor(
            _postgres, CloudMetricsHttp, () => Targets.AzureMonitorCredentials.Current.Get(), _logger));

    /// <summary>#12299: hands this runner the Azure Monitor ingestor <see cref="PublishedAzureCpuIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureCpuIngestorForTests(Targets.AzureMonitorCpuIngestor ingestor) => Volatile.Write(ref _azureCpu, ingestor);

    private Targets.GoogleMonitorCpuIngestor? _googleCpu;

    internal Targets.GoogleMonitorCpuIngestor PublishedGoogleCpuIngestor()
        => LazyInitializer.EnsureInitialized(ref _googleCpu, () => new Targets.GoogleMonitorCpuIngestor(
            _postgres, CloudMetricsHttp, () => Targets.GoogleCloudCredentials.Current.GetAsync(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedGoogleCpuIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and token.</summary>
    internal void UseGoogleCpuIngestorForTests(Targets.GoogleMonitorCpuIngestor ingestor) => Volatile.Write(ref _googleCpu, ingestor);

    /// <summary>
    /// Instance CPU for Aurora and RDS Postgres, read from the AWS Performance Insights API (#2719). The only route:
    /// PostgreSQL exposes no instance-level CPU signal, so a self-hosted target has no <c>pg_read_file</c>-style fallback (see
    /// <see cref="PgCpuUtilizationCollector"/>). Reported as a normal <see cref="CollectorRunResult"/>.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgCpuAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        /* #12299 part B: an Azure flexible server with a resource id is read from Azure Monitor, the one source it has. The Aurora and RDS path
           below is not reached for it: an Azure host is never an RDS endpoint. */
        if (server.Target.IsAzurePostgres)
        {
            var azure = await PublishedAzureCpuIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.Config.AzureResourceId, cancellationToken);
            var (azureSqlMs, azureStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, azure.StoreMs);

            return new CollectorRunResult(azure.Rows, azureSqlMs, azureStorageMs, CollectorContext.NoMeasurements,
                azure.Rows == 0 ? "no new Azure Monitor CPU samples this cycle" : null);
        }

        if (server.Target.IsGooglePostgres)
        {
            var google = await PublishedGoogleCpuIngestor().IngestAsync(
                server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb, cancellationToken);
            var (googleSqlMs, googleStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, google.StoreMs);

            return new CollectorRunResult(google.Rows, googleSqlMs, googleStorageMs, CollectorContext.NoMeasurements,
                google.Rows == 0 ? "no new Google Cloud CPU sample this cycle" : null);
        }

        var rdsCpu = PublishedRdsCpuIngestor();

        var outcome = await LimitedRdsAsync(server, host, (store, limited) => rdsCpu.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, store, limited), cancellationToken);

        /* #9523: booked the way the three log ingests are. The watermark read and the COPY are storage time, and
           the Describe calls and the Performance Insights call are the fetch. */
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            outcome.ReadGapNote is { } gap
                ? EnumeratedCollectorDriver.MergeNotes(RdsIngestNote(outcome, PiCpuNotReachedNote, PiCpuEmptyNote), gap)
                : RdsIngestNote(outcome, PiCpuNotReachedNote, PiCpuEmptyNote));
    }

    /// <summary>
    /// Waits by statement for an Aurora target, from Performance Insights <c>DescribeDimensionKeys</c> (#12055, step 2). The only route: the service's
    /// <c>pg_stat_activity</c> sampler sees one second in thirty, and Performance Insights samples every second.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgWaitInsightsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var ingestor = PublishedRdsWaitsIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        var outcome = await LimitedRdsAsync(server, host, (store, limited) => ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey,
            CollectorFrequencyMinutesFor("pg_wait_insights", server.ServerId), store, limited), cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        var note = RdsIngestNote(outcome, PiWaitsNotReachedNote, PiWaitsEmptyNote);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            outcome.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(note, gap) : note);
    }

    private Targets.AzureActivityLogIngestor? _azureEvents;

    internal Targets.AzureActivityLogIngestor PublishedAzureEventsIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureEvents, () => new Targets.AzureActivityLogIngestor(
            _postgres, CloudMetricsHttp, () => Targets.AzureMonitorCredentials.Current.Get(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedAzureEventsIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureEventsIngestorForTests(Targets.AzureActivityLogIngestor ingestor) => Volatile.Write(ref _azureEvents, ingestor);

    private Targets.GoogleLogIngestor? _googleLogs;

    internal Targets.GoogleLogIngestor PublishedGoogleLogIngestor()
        => LazyInitializer.EnsureInitialized(ref _googleLogs, () => new Targets.GoogleLogIngestor(
            _postgres, CloudLogsHttp, () => Targets.GoogleCloudCredentials.Current.GetAsync(), GetCollectorStateAsync, SaveCollectorStateAsync, _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedGoogleLogIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and token.</summary>
    internal void UseGoogleLogIngestorForTests(Targets.GoogleLogIngestor ingestor) => Volatile.Write(ref _googleLogs, ingestor);

    /// <summary>Deadlocks of a Cloud SQL or AlloyDB server, from Google Cloud Logging (#13228).</summary>
    public async Task<CollectorRunResult> IngestGoogleDeadlocksAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var outcome = await PublishedGoogleLogIngestor().IngestDeadlocksAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb,
            await GoogleLogFormatAsync(server, cancellationToken), cancellationToken);
        return GoogleLogResult(server, started, 0, outcome, "no new deadlock in Google Cloud Logging this cycle");
    }

    /// <summary>Classified log events of a Cloud SQL or AlloyDB server, from Google Cloud Logging (#13228).</summary>
    public async Task<CollectorRunResult> IngestGoogleLogEventsAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        /* #4004: no key, no hashing. */
        var logHashKey = _logHashKey ?? throw new InvalidOperationException(PgLogHashKey.UnavailableMessage);
        var started = Stopwatch.GetTimestamp();
        var outcome = await PublishedGoogleLogIngestor().IngestLogEventsAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb,
            await GoogleLogFormatAsync(server, cancellationToken), logHashKey, RdsLogEventIngestor.MonitoringLoginOf(server.ConnectionString), cancellationToken);
        ForgetPgLogErrorVerbosityIfReread(outcome.Ingest.ErrorVerbosityReread, server);
        return GoogleLogResult(server, started, 0, outcome, "no new classifiable log event in Google Cloud Logging this cycle");
    }

    /// <summary>Captured plans of a Cloud SQL or AlloyDB server, from Google Cloud Logging (#13228).</summary>
    public async Task<CollectorRunResult> IngestGooglePlansAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var notLoaded = await AutoExplainNotLoadedReasonAsync(server.ServerId, cancellationToken, "log in Google Cloud Logging");
        var readinessMs = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        if (notLoaded is not null)
        {
            throw new PgPlanCapturePreconditionException(notLoaded);
        }

        var outcome = await PublishedGoogleLogIngestor().IngestPlansAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb,
            await GoogleLogFormatAsync(server, cancellationToken), cancellationToken);
        return GoogleLogResult(server, started, readinessMs, outcome, "no new auto_explain plan in Google Cloud Logging this cycle");
    }

    private async Task<Targets.GoogleLogFormat> GoogleLogFormatAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var (timezoneIsUtc, zoneCheck) = await TryReadLogTimezoneAsync(server, cancellationToken);
        var (_, verbosity) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken, readErrorVerbosity: true);
        return new Targets.GoogleLogFormat(timezoneIsUtc, await StoredLogLinePrefixAsync(server.ServerId, cancellationToken), verbosity, zoneCheck);
    }

    private CollectorRunResult GoogleLogResult(ServerRuntime server, long started, long readinessMs, Targets.GoogleLogOutcome outcome, string nothingNewNote)
    {
        var ingest = outcome.Ingest;
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, readinessMs + ingest.StoreMs);
        var measurements = MeasurementsFor(server, ingest.ForeignZoneLines, forgedCaptures: ingest.ForgedCaptures, raiseShapedSkipped: ingest.RaiseShapedSkipped,
            slowStatementsDropped: ingest.SlowStatementsDropped, unreadablePlans: ingest.UnreadablePlans);
        var note = ingest.Rows > 0 ? null
            : outcome.SawAnyLine ? nothingNewNote
            : nothingNewNote + " (Google sent no line for this read)";
        return new CollectorRunResult(ingest.Rows, sqlMs, storageMs, measurements,
            ingest.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(note, gap) : note);
    }

    private Targets.AzureLogIngestor? _azureLogs;

    internal Targets.AzureLogIngestor PublishedAzureLogIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureLogs, () => new Targets.AzureLogIngestor(
            _postgres, CloudLogsHttp, () => Targets.AzureMonitorCredentials.Current.Get(), GetCollectorStateAsync, SaveCollectorStateAsync, _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedAzureLogIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureLogIngestorForTests(Targets.AzureLogIngestor ingestor) => Volatile.Write(ref _azureLogs, ingestor);

    /// <summary>Deadlocks of an Azure flexible server, from its server log files (#13238).</summary>
    public async Task<CollectorRunResult> IngestAzureDeadlocksAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var outcome = await PublishedAzureLogIngestor().IngestDeadlocksAsync(
            server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, await AzureLogFormatAsync(server, cancellationToken), cancellationToken);
        return AzureLogResult(server, started, 0, outcome, "no new deadlock in the Azure server log files this cycle");
    }

    /// <summary>Classified log events of an Azure flexible server, from its server log files (#13238).</summary>
    public async Task<CollectorRunResult> IngestAzureLogEventsAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        /* #4004: no key, no hashing. */
        var logHashKey = _logHashKey ?? throw new InvalidOperationException(PgLogHashKey.UnavailableMessage);
        var started = Stopwatch.GetTimestamp();
        var outcome = await PublishedAzureLogIngestor().IngestLogEventsAsync(
            server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, await AzureLogFormatAsync(server, cancellationToken),
            logHashKey, RdsLogEventIngestor.MonitoringLoginOf(server.ConnectionString), cancellationToken);
        return AzureLogResult(server, started, 0, outcome, "no new classifiable log event in the Azure server log files this cycle");
    }

    /// <summary>Captured plans of an Azure flexible server, from its server log files (#13238).</summary>
    public async Task<CollectorRunResult> IngestAzurePlansAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var notLoaded = await AutoExplainNotLoadedReasonAsync(server.ServerId, cancellationToken, "Azure server log");
        var readinessMs = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        if (notLoaded is not null)
        {
            throw new PgPlanCapturePreconditionException(notLoaded);
        }

        var outcome = await PublishedAzureLogIngestor().IngestPlansAsync(
            server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, await AzureLogFormatAsync(server, cancellationToken), cancellationToken);
        return AzureLogResult(server, started, readinessMs, outcome, "no new auto_explain plan in the Azure server log files this cycle");
    }

    private async Task<Targets.AzureLogFormat> AzureLogFormatAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        var (_, verbosity) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken, readErrorVerbosity: true);
        return new Targets.AzureLogFormat(await StoredLogLinePrefixAsync(server.ServerId, cancellationToken), verbosity);
    }

    private CollectorRunResult AzureLogResult(ServerRuntime server, long started, long readinessMs, Targets.RdsIngestOutcome ingest, string nothingNewNote)
    {
        ForgetPgLogErrorVerbosityIfReread(ingest.ErrorVerbosityReread, server);
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, readinessMs + ingest.StoreMs);
        var measurements = MeasurementsFor(server, ingest.ForeignZoneLines, forgedCaptures: ingest.ForgedCaptures, raiseShapedSkipped: ingest.RaiseShapedSkipped,
            slowStatementsDropped: ingest.SlowStatementsDropped, unreadablePlans: ingest.UnreadablePlans);
        var note = ingest.Rows > 0 ? null : nothingNewNote;
        return new CollectorRunResult(ingest.Rows, sqlMs, storageMs, measurements,
            ingest.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(note, gap) : note);
    }

    private Targets.GoogleOperationsIngestor? _googleEvents;

    internal Targets.GoogleOperationsIngestor PublishedGoogleEventsIngestor()
        => LazyInitializer.EnsureInitialized(ref _googleEvents, () => new Targets.GoogleOperationsIngestor(
            _postgres, CloudMetricsHttp, () => Targets.GoogleCloudCredentials.Current.GetAsync(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedGoogleEventsIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and token.</summary>
    internal void UseGoogleEventsIngestorForTests(Targets.GoogleOperationsIngestor ingestor) => Volatile.Write(ref _googleEvents, ingestor);

    /// <summary>
    /// The control-plane events of an Aurora or RDS PostgreSQL target from RDS <c>DescribeEvents</c> (#12056), or of an Azure
    /// flexible server with a resource id from the Azure Activity Log, or of a Google one from its operations list. The only routes, since a failover or restart is not visible from a database connection. The collector's own gate
    /// (<see cref="PgInstanceEventsCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceEventsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        if (server.Target.IsAzurePostgres)
        {
            var azure = await PublishedAzureEventsIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.Config.AzureResourceId, cancellationToken);
            var (azureSqlMs, azureStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, azure.StoreMs);
            var azureNote = azure.Rows == 0 ? "no new Azure Activity Log event this cycle" : null;

            return new CollectorRunResult(azure.Rows, azureSqlMs, azureStorageMs, CollectorContext.NoMeasurements,
                azure.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(azureNote, gap) : azureNote);
        }

        if (server.Target.IsGooglePostgres)
        {
            return await IngestGoogleEventsAsync(server, PgInstanceEventsCollector.Instance, cancellationToken);
        }

        var ingestor = PublishedRdsEventsIngestor();

        var outcome = await LimitedRdsAsync(server, host, (store, limited) => ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, store: store, cancellationToken: limited), cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        var note = RdsIngestNote(outcome, RdsEventsNotReachedNote, RdsEventsEmptyNote);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            outcome.ReadGapNote is { } cut ? EnumeratedCollectorDriver.MergeNotes(note, cut) : note);
    }

    /// <summary>The operations of a SQL Server on Google Cloud SQL (#13241), the Azure Activity Log of an Azure SQL target (#13243) or the RDS events of one on Amazon RDS (#13242).</summary>
    public Task<CollectorRunResult> IngestInstanceCloudEventsAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        server.Target.IsAzureSql
            ? RunAzureSqlAsync(PublishedAzureEventsIngestor().IngestAsync(
                server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, cancellationToken,
                InstanceCloudEventsCollector.Instance, server.Config.Database), "no new Azure Activity Log event this cycle")
            : server.Target.IsAwsRds
            ? RunSqlServerRdsAsync(server, RdsEventsEmptyNote, readsCloudWatch: false, (host, store, ct) => PublishedRdsEventsIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, InstanceCloudEventsCollector.Instance, store, ct), cancellationToken)
            : IngestGoogleEventsAsync(server, InstanceCloudEventsCollector.Instance, cancellationToken);

    private static async Task<CollectorRunResult> RunAzureSqlAsync(Task<RdsIngestOutcome> run, string? emptyNote)
    {
        var started = Stopwatch.GetTimestamp();
        var azure = await run;
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, azure.StoreMs);
        var note = azure.Rows == 0 ? emptyNote : null;

        return new CollectorRunResult(azure.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            azure.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(note, gap) : note);
    }

    private Targets.AwsHostCredentials _awsHost = new();

    /// <summary>The tests' way to say whether the monitoring host has AWS credentials, without a search.</summary>
    internal void UseAwsHostCredentialsForTests(Targets.AwsHostCredentials credentials) => _awsHost = credentials;

    /// <summary>The AWS read of a PostgreSQL server under the run's time limit (#13272). A host that is not an RDS endpoint makes no AWS call.</summary>
    private Task<RdsIngestOutcome> LimitedRdsAsync(
        ServerRuntime server, string host, Func<Targets.RdsStorePhase, CancellationToken, Task<RdsIngestOutcome>> ingest, CancellationToken cancellationToken)
    {
        var store = new Targets.RdsStorePhase();

        return Targets.RdsEndpoint.TryParse(host) is { } endpoint
            ? Targets.RdsRunLimit.RunAsync(
                _awsHost.RunLimit, _awsRoles, server.Config.AwsRoleKey, endpoint.Region, store, limited => ingest(store, limited), cancellationToken)
            : ingest(store, cancellationToken);
    }

    private async Task<CollectorRunResult> RunSqlServerRdsAsync(
        ServerRuntime server, string nothingNewNote, bool readsCloudWatch,
        Func<string, Targets.RdsStorePhase, CancellationToken, Task<RdsIngestOutcome>> ingest, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var (outcome, note) = await Targets.SqlServerRdsRun.RunAsync(server, _awsHost, _awsRoles, readsCloudWatch, ingest, cancellationToken);
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements, note ?? outcome.ReadGapNote ?? (outcome.Rows == 0 ? nothingNewNote : null));
    }

    private async Task<CollectorRunResult> IngestGoogleEventsAsync(
        ServerRuntime server, CollectorDefinitionBase<PgInstanceEventsCollector.Row> into, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var google = await PublishedGoogleEventsIngestor().IngestAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb, cancellationToken, into);
        var (googleSqlMs, googleStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, google.StoreMs);
        var googleNote = google.Rows == 0 ? "no new Google Cloud operation this cycle" : null;

        return new CollectorRunResult(google.Rows, googleSqlMs, googleStorageMs, CollectorContext.NoMeasurements,
            google.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(googleNote, gap) : googleNote);
    }

    private RdsInstanceMetricsIngestor? _rdsMetrics;

    internal RdsInstanceMetricsIngestor PublishedRdsMetricsIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsMetrics, () => new RdsInstanceMetricsIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, roles: _awsRoles));

    /// <summary>#12056: hands this runner the signals ingestor <see cref="PublishedRdsMetricsIngestor"/> returns, so a test can run the worker's dispatch over a fake CloudWatch client.</summary>
    internal void UseRdsMetricsIngestorForTests(RdsInstanceMetricsIngestor ingestor) => Volatile.Write(ref _rdsMetrics, ingestor);

    private Targets.AzureMonitorMetricsIngestor? _azureMetrics;

    internal Targets.AzureMonitorMetricsIngestor PublishedAzureMetricsIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureMetrics, () => new Targets.AzureMonitorMetricsIngestor(
            _postgres, CloudMetricsHttp, () => Targets.AzureMonitorCredentials.Current.Get(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedAzureMetricsIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureMetricsIngestorForTests(Targets.AzureMonitorMetricsIngestor ingestor) => Volatile.Write(ref _azureMetrics, ingestor);

    private Targets.GoogleMonitorMetricsIngestor? _googleMetrics;

    internal Targets.GoogleMonitorMetricsIngestor PublishedGoogleMetricsIngestor()
        => LazyInitializer.EnsureInitialized(ref _googleMetrics, () => new Targets.GoogleMonitorMetricsIngestor(
            _postgres, CloudMetricsHttp, () => Targets.GoogleCloudCredentials.Current.GetAsync(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedGoogleMetricsIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and token.</summary>
    internal void UseGoogleMetricsIngestorForTests(Targets.GoogleMonitorMetricsIngestor ingestor) => Volatile.Write(ref _googleMetrics, ingestor);

    /// <summary>
    /// The instance signals of an Aurora or RDS target from CloudWatch (#12056), or of an Azure flexible server with a resource id
    /// from Azure Monitor, or of a Google one from Cloud Monitoring. The only routes, and the collector's own gate
    /// (<see cref="PgInstanceMetricsCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceMetricsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        if (server.Target.IsAzurePostgres)
        {
            var azure = await PublishedAzureMetricsIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.Config.AzureResourceId, cancellationToken);
            var (azureSqlMs, azureStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, azure.StoreMs);
            var azureNote = azure.Rows == 0 ? "no new Azure Monitor signal datapoint this cycle" : null;

            return new CollectorRunResult(azure.Rows, azureSqlMs, azureStorageMs, CollectorContext.NoMeasurements,
                azure.ReadGapNote is { } gap ? EnumeratedCollectorDriver.MergeNotes(azureNote, gap) : azureNote);
        }

        if (server.Target.IsGooglePostgres)
        {
            return await IngestGoogleMetricsAsync(server, PgInstanceMetricsCollector.Instance, cancellationToken);
        }

        var ingestor = PublishedRdsMetricsIngestor();

        var outcome = await LimitedRdsAsync(server, host, (store, limited) => ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, store: store, cancellationToken: limited), cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, RdsMetricsNotReachedNote, RdsMetricsEmptyNote));
    }

    /// <summary>The Cloud Monitoring figures of a SQL Server on Google Cloud SQL (#13241), the Azure Monitor ones of an Azure SQL target (#13243) or the CloudWatch ones on Amazon RDS (#13242).</summary>
    public Task<CollectorRunResult> IngestInstanceCloudMetricsAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        server.Target.IsAzureSql
            ? RunAzureSqlAsync(PublishedAzureMetricsIngestor().IngestAsync(
                server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, cancellationToken,
                InstanceCloudMetricsCollector.Instance, server.Config.Database), "no new Azure Monitor signal datapoint this cycle")
            : server.Target.IsAwsRds
            ? RunSqlServerRdsAsync(server, RdsMetricsEmptyNote, readsCloudWatch: true, (host, store, ct) => PublishedRdsMetricsIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, InstanceCloudMetricsCollector.Instance, store, ct), cancellationToken)
            : IngestGoogleMetricsAsync(server, InstanceCloudMetricsCollector.Instance, cancellationToken);

    private async Task<CollectorRunResult> IngestGoogleMetricsAsync(
        ServerRuntime server, CollectorDefinitionBase<PgInstanceMetricsCollector.Row> into, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var google = await PublishedGoogleMetricsIngestor().IngestAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb, cancellationToken, into);
        var (googleSqlMs, googleStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, google.StoreMs);

        return new CollectorRunResult(google.Rows, googleSqlMs, googleStorageMs, CollectorContext.NoMeasurements,
            google.Rows == 0 ? "no new Google Cloud signal this cycle" : null);
    }

    private RdsInstanceClusterIngestor? _rdsCluster;

    internal RdsInstanceClusterIngestor PublishedRdsClusterIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsCluster, () => new RdsInstanceClusterIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, roles: _awsRoles));

    /// <summary>#12056: hands this runner the cluster ingestor <see cref="PublishedRdsClusterIngestor"/> returns, so a test can run the worker's dispatch over a fake RDS client.</summary>
    internal void UseRdsClusterIngestorForTests(RdsInstanceClusterIngestor ingestor) => Volatile.Write(ref _rdsCluster, ingestor);

    private Targets.GoogleInstancesIngestor? _googleInstances;

    internal Targets.GoogleInstancesIngestor PublishedGoogleInstancesIngestor()
        => LazyInitializer.EnsureInitialized(ref _googleInstances, () => new Targets.GoogleInstancesIngestor(
            _postgres, CloudMetricsHttp, () => Targets.GoogleCloudCredentials.Current.GetAsync(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedGoogleInstancesIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and token.</summary>
    internal void UseGoogleInstancesIngestorForTests(Targets.GoogleInstancesIngestor ingestor) => Volatile.Write(ref _googleInstances, ingestor);

    /// <summary>
    /// The cluster shape and pending maintenance of an Aurora or RDS target (#12056), or of a Google one from its instance list (#13239). The only routes, and the collector's own
    /// gate (<see cref="PgInstanceClusterCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceClusterAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();

        if (server.Target.IsGooglePostgres)
        {
            return await IngestGoogleInstancesAsync(server, PgInstanceClusterCollector.Instance, cancellationToken);
        }

        var ingestor = PublishedRdsClusterIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var outcome = await LimitedRdsAsync(server, host, (store, limited) => ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, store: store, cancellationToken: limited), cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, RdsClusterNotReachedNote, RdsClusterEmptyNote));
    }

    private Targets.AzureSqlInstancesIngestor? _azureSqlInstances;

    internal Targets.AzureSqlInstancesIngestor PublishedAzureSqlInstancesIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureSqlInstances, () => new Targets.AzureSqlInstancesIngestor(
            _postgres, CloudMetricsHttp, () => Targets.AzureMonitorCredentials.Current.Get(), _logger));

    /// <summary>Hands this runner the ingestor <see cref="PublishedAzureSqlInstancesIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureSqlInstancesIngestorForTests(Targets.AzureSqlInstancesIngestor ingestor) => Volatile.Write(ref _azureSqlInstances, ingestor);

    /// <summary>The instances and maintenance of a SQL Server on Google Cloud SQL (#13241) or Amazon RDS (#13242), or the databases or managed instance of an Azure SQL target (#13243).</summary>
    public Task<CollectorRunResult> IngestInstanceCloudStateAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        server.Target.IsAzureSql
            ? RunAzureSqlAsync(PublishedAzureSqlInstancesIngestor().IngestAsync(
                server.ServerId, server.StorageName, server.Config.Host, server.Config.AzureResourceId, server.Config.Database, cancellationToken), null)
            : server.Target.IsAwsRds
            ? RunSqlServerRdsAsync(server, RdsClusterEmptyNote, readsCloudWatch: false, (host, store, ct) => PublishedRdsClusterIngestor().IngestAsync(
                server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, InstanceCloudStateCollector.Instance, store, ct), cancellationToken)
            : IngestGoogleInstancesAsync(server, InstanceCloudStateCollector.Instance, cancellationToken);

    private async Task<CollectorRunResult> IngestGoogleInstancesAsync(
        ServerRuntime server, CollectorDefinitionBase<PgInstanceClusterCollector.Row> into, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var google = await PublishedGoogleInstancesIngestor().IngestAsync(
            server.ServerId, server.StorageName, server.Config.GoogleResourceName, server.Target.IsAlloyDb, cancellationToken, into);
        var (googleSqlMs, googleStorageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, google.StoreMs);

        return new CollectorRunResult(google.Rows, googleSqlMs, googleStorageMs, CollectorContext.NoMeasurements, null);
    }

    private PatroniIngestor? _patroni;

    internal PatroniIngestor PublishedPatroniIngestor()
        => LazyInitializer.EnsureInitialized(ref _patroni, () => new PatroniIngestor(_postgres, logger: _logger));

    /// <summary>#12875: hands this runner a Patroni ingestor over a fake HTTP handler.</summary>
    internal void UsePatroniIngestorForTests(PatroniIngestor ingestor) => Volatile.Write(ref _patroni, ingestor);

    public Task<CollectorRunResult> IngestPgPatroniClusterAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        RunPatroniAsync(server, PublishedPatroniIngestor().IngestClusterAsync, cancellationToken);

    public Task<CollectorRunResult> IngestPgPatroniHistoryAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        RunPatroniAsync(server, PublishedPatroniIngestor().IngestHistoryAsync, cancellationToken);

    private static async Task<CollectorRunResult> RunPatroniAsync(
        ServerRuntime server,
        Func<int, string, PatroniOptions, string?, CancellationToken, Task<PatroniIngestOutcome>> ingest,
        CancellationToken cancellationToken)
    {
        var addresses = PatroniUrlsSetting.Parse(server.Target.PatroniUrls)
            ?? throw new PatroniSetupException("The Patroni addresses are not 1 to 5 http or https addresses with no path or user name.");

        var started = Stopwatch.GetTimestamp();

        /* MachineIdentity is the system identifier, a colon and the port. */
        var outcome = await ingest(
            server.ServerId, server.StorageName,
            new PatroniOptions(addresses, server.Config.TrustServerCertificate),
            server.MachineIdentity?.Split(':')[0], cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements, outcome.Note);
    }

    private PgBouncerIngestor? _pgBouncer;

    internal PgBouncerIngestor PublishedPgBouncerIngestor()
        => LazyInitializer.EnsureInitialized(ref _pgBouncer, () => new PgBouncerIngestor(_postgres, _logger));

    public Task<CollectorRunResult> IngestPgPgBouncerPoolsAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        RunPgBouncerAsync(server, PublishedPgBouncerIngestor().IngestPoolsAsync, cancellationToken);

    public Task<CollectorRunResult> IngestPgPgBouncerStatsAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        RunPgBouncerAsync(server, PublishedPgBouncerIngestor().IngestStatsAsync, cancellationToken);

    public Task<CollectorRunResult> IngestPgPgBouncerClientsAsync(ServerRuntime server, CancellationToken cancellationToken) =>
        RunPgBouncerAsync(server, PublishedPgBouncerIngestor().IngestClientsAsync, cancellationToken);

    private static async Task<CollectorRunResult> RunPgBouncerAsync(
        ServerRuntime server,
        Func<int, string, IReadOnlyList<PgBouncerConsoleOptions>, CancellationToken, Task<PgBouncerIngestOutcome>> ingest,
        CancellationToken cancellationToken)
    {
        /* A password reference that does not resolve throws here, before any connection. */
        var options = PgBouncerSignIn.ConsoleOptions(server.Config);

        var started = Stopwatch.GetTimestamp();
        var outcome = await ingest(server.ServerId, server.StorageName, options, cancellationToken);
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements, outcome.Note);
    }

    /// <summary>AWS answered and reported no instance for this target.</summary>
    internal const string RdsClusterEmptyNote = "AWS reported no cluster member or pending maintenance action this cycle";

    /// <summary>AWS was never asked: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsClusterNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so the RDS cluster shape was not queried - "
        + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>CloudWatch answered and held no datapoint newer than the stored one.</summary>
    internal const string RdsMetricsEmptyNote = "no new CloudWatch signal datapoint this cycle";

    /// <summary>CloudWatch was never asked: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsMetricsNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so CloudWatch was not queried - "
        + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>DescribeEvents answered and held no event newer than the stored one.</summary>
    internal const string RdsEventsEmptyNote = "no new RDS events this cycle";

    /// <summary>DescribeEvents was never asked: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsEventsNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so the RDS event API was not queried - "
        + CollectorHealthClassifier.DidNotLookNoteWords;

    /* #3017: the notes an AWS-API ingest cycle leaves in collection_log, in pairs: one says the source was read and held
       nothing, the other says it was never asked. A single sentence for both claimed things about a log nobody opened.
       Named constants so each pair can be asserted different. No host is interpolated: collection_log ships in support
       bundles, and the fact worth recording is the kind of target. */

    /// <summary>The plan log was read and no auto_explain block in it was new.</summary>
    internal const string RdsPlanLogEmptyNote = "no new auto_explain plans in the RDS log window";

    /// <summary>The plan log was never opened: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsPlanLogNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so no RDS log was requested and no plan "
        + "capture was attempted - " + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>The deadlock log was read and held no new deadlock.</summary>
    internal const string RdsDeadlockLogEmptyNote = "no new deadlocks in the RDS log window";

    /// <summary>The deadlock log was never opened: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsDeadlockLogNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so no RDS log was requested and no deadlock "
        + "capture was attempted - " + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>The log was read and no line in it classified to a family (#3601).</summary>
    internal const string RdsLogEventsEmptyNote = "no new classifiable log events in the RDS log window";

    /// <summary>The log was never opened: this host is not an RDS or Aurora endpoint.</summary>
    internal const string RdsLogEventsNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so no RDS log was requested and no log-event "
        + "capture was attempted - " + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>Performance Insights answered and had no new CPU sample.</summary>
    internal const string PiCpuEmptyNote = "no new Performance Insights CPU samples this cycle";

    /// <summary>Performance Insights was never queried: this host is not an RDS or Aurora endpoint.</summary>
    internal const string PiCpuNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so Performance Insights was not queried and "
        + "no instance CPU was attempted - " + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>Performance Insights answered and had no new load by statement and wait.</summary>
    internal const string PiWaitsEmptyNote = "no new Performance Insights waits by statement this cycle";

    /// <summary>Performance Insights was never queried: this host is not an RDS or Aurora endpoint.</summary>
    internal const string PiWaitsNotReachedNote =
        "this target's host is not an RDS or Aurora endpoint, so Performance Insights was not queried and "
        + "no waits by statement were attempted - " + CollectorHealthClassifier.DidNotLookNoteWords;

    /// <summary>
    /// The <c>collection_log</c> note for one AWS-API ingest cycle (#3017). Not reached is asked FIRST: a cycle that never
    /// made an AWS call knows nothing about the source, so <paramref name="nothingNewNote"/>, a claim about what the source
    /// held, must not be reachable from it. A productive cycle leaves no note, since the rows are the statement.
    /// </summary>
    internal static string? RdsIngestNote(RdsIngestOutcome outcome, string notReachedNote, string nothingNewNote) =>
        !outcome.SourceReached ? notReachedNote
        : outcome.Rows == 0 ? nothingNewNote
        : null;

    /// <summary>
    /// The per-database phase line for a database that faulted (#2896), shared by both fault arms.
    /// <para>Gated on <c>PerDatabasePhasesMeasured</c>, set only in the connect's <c>finally</c>, so false means the fault came
    /// before the connect. Read the running stopwatch exactly once (#2472) or the terms will not sum to the total.</para>
    /// <para>Keep the success line's decomposition substring: tooling outside this repo parses it (#2811/#2851). The tail
    /// differs so a failed database does not read as a quiet one. Nothing is persisted (#2860).</para>
    /// </summary>
    internal static void LogPerDatabaseFaultSplit(
        ILogger? logger,
        LogLevel level,
        CollectorContext context,
        Stopwatch? databaseSqlSlice,
        string displayName,
        string collectorName,
        string databaseName,
        string outcome)
    {
        if (databaseSqlSlice is null)
        {
            return;
        }

        var databaseSqlMs = databaseSqlSlice.ElapsedMilliseconds;
        if (context.PerDatabasePhasesFrom(databaseSqlMs) is not { } phases)
        {
            return;
        }

        logger?.Log(
            level,
            "  [{Server}] {Collector} [{Database}] {Outcome} after sql:{SqlMs}ms = connect:{ConnectMs}ms + open:{OpenMs}ms + drain:{DrainMs}ms + other:{OtherMs}ms (nothing stored)",
            displayName, collectorName, databaseName, outcome, databaseSqlMs,
            phases.ConnectMs, phases.OpenMs, phases.DrainMs, phases.OtherMs);
    }

    /// <summary>
    /// The three collectors that open <see cref="PgServerLogTail.TailCteSql"/> (#4046 part 1c), eligible for the
    /// <see cref="PgReadBinaryFileCapability"/> check and the binary route. <c>ReadsServerLogWithPgReadFile</c> in
    /// <c>DarlingWorker</c> keeps its own copy of the set for the fault message.
    /// </summary>
    private static bool ReadsPgServerLogTail(string collectorName) =>
        collectorName is "pg_log_events" or "pg_deadlocks" or "pg_plan_capture";

    /// <summary>
    /// #12106: sets <see cref="CollectorContext.PgControlCheckpointGranted"/> for <c>pg_write_stats</c> on a PostgreSQL target
    /// from <see cref="PgControlCheckpointCapability"/> (its own hourly cache). Every other collector costs no round trip, and
    /// Aurora is never asked since the collector sends no timeline column there.
    /// </summary>
    internal static async ValueTask ResolvePgControlCheckpointGrantAsync(
        CollectorContext context,
        string collectorName,
        DbConnection targetConnection,
        ServerRuntime server,
        CancellationToken cancellationToken)
    {
        if (server.Target.Engine == CollectorTargetEngine.PostgreSql && collectorName == "pg_write_stats" && !server.Target.IsAurora)
        {
            context.PgControlCheckpointGranted = await PgControlCheckpointCapability.IsGrantedAsync(
                targetConnection, ReadBinaryFileCacheKey(server), cancellationToken);
        }
    }

    /// <summary>
    /// #4046 part 1c: sets <see cref="CollectorContext.PgReadBinaryFileGranted"/> for a PostgreSQL log-tail collector from
    /// <see cref="PgReadBinaryFileCapability"/> (its own hourly cache). Every other collector stays on the text route with no
    /// round trip. Its own method so the gate is testable without a live target.
    /// </summary>
    internal static async ValueTask ResolvePgReadBinaryFileGrantAsync(
        CollectorContext context,
        string collectorName,
        DbConnection targetConnection,
        ServerRuntime server,
        CancellationToken cancellationToken)
    {
        if (server.Target.Engine == CollectorTargetEngine.PostgreSql && ReadsPgServerLogTail(collectorName))
        {
            /* #6866: a named local log_timezone is proved against the target by a connection of its own, since the
               tail read below holds this one open while the collector parses. */
            context.PgLogZoneResolver = CreatePgLogZoneResolver(server);

            /* #12086: the login the sampler's own sleeps run under, so pg_log_events leaves them out of the slow-statement family. */
            context.PgMonitoringLogin = RdsLogEventIngestor.MonitoringLoginOf(server.ConnectionString);

            var targetKey = ReadBinaryFileCacheKey(server);
            context.PgReadBinaryFileGranted = await PgReadBinaryFileCapability.IsGrantedAsync(
                targetConnection, targetKey, cancellationToken);

            /* #12102: the same shape for pg_current_logfile, so a login without it is sent the listing-only tail. */
            context.PgCurrentLogFileGranted = await PgCurrentLogFileCapability.IsGrantedAsync(
                targetConnection, targetKey, cancellationToken);

            /* #4062: the binary route decodes in the connected database's own server_encoding, never a
               default, so PgLogEncoding is only ever set alongside a true grant — see the property's own
               remarks on CollectorContext. */
            context.PgLogEncoding = context.PgReadBinaryFileGranted
                && PgReadBinaryFileCapability.TryGetCachedEncoding(targetKey, out var encoding)
                    ? encoding
                    : null;
        }

        /* #4053: the collectors in RoutedCollectors read the csvlog tail once this is on. Checked on the same connection,
           before BuildQuery picks the tail. RoutedCollectors is shared with the invalidation arms in DarlingWorker, so the
           probe and the drop agree on which collectors this cache answers for. */
        if (server.Target.Engine == CollectorTargetEngine.PostgreSql
            && PgLogFormatCapability.RoutedCollectors.Contains(collectorName))
        {
            /* #4053 part a2: one probe answers both flags (PgLogFormatCapability's own cache), so asking
               for jsonlog right after csvlog on a cache miss still costs one round trip, not two. */
            context.PgLogUsesCsvlog = await PgLogFormatCapability.IsCsvlogEnabledAsync(
                targetConnection, ReadBinaryFileCacheKey(server), cancellationToken);
            context.PgLogUsesJsonlog = await PgLogFormatCapability.IsJsonlogEnabledAsync(
                targetConnection, ReadBinaryFileCacheKey(server), cancellationToken);
        }
    }

    /// <summary>
    /// #12075: sets <see cref="CollectorContext.PgLogErrorVerbosity"/> for <c>pg_log_events</c>. It rides the format probe's
    /// cache entry, so it runs after <see cref="ResolvePgReadBinaryFileGrantAsync"/> on the same connection. A failed or
    /// forgotten value is asked again next cycle. csvlog and jsonlog targets stay Unknown (#12078).
    /// </summary>
    internal static async ValueTask ResolvePgLogErrorVerbosityAsync(
        CollectorContext context,
        string collectorName,
        DbConnection targetConnection,
        ServerRuntime server,
        CancellationToken cancellationToken)
    {
        var routesToStderr = !context.PgLogUsesCsvlog && !context.PgLogUsesJsonlog;

        if (server.Target.Engine == CollectorTargetEngine.PostgreSql && collectorName == "pg_log_events" && routesToStderr)
        {
            context.PgLogErrorVerbosity = await PgLogFormatCapability.ErrorVerbosityAsync(
                targetConnection, ReadBinaryFileCacheKey(server), cancellationToken);
        }
    }

    /// <summary>
    /// #12078: when a stderr read reported its entries were in the other format than the verbosity it was given names
    /// (<see cref="CollectorContext.PgLogErrorVerbosityReread"/> on the file route, <see cref="RdsIngestOutcome.ErrorVerbosityReread"/>
    /// on the managed route), forgets the target's cached <c>log_error_verbosity</c> so the next cycle asks the server again,
    /// at most once in the cache's lifetime. Nothing else in the entry changes.
    /// </summary>
    internal static void ForgetPgLogErrorVerbosityIfReread(bool reread, ServerRuntime server)
    {
        if (reread)
        {
            PgLogFormatCapability.ForgetErrorVerbosity(ReadBinaryFileCacheKey(server));
        }
    }

    /// <summary>
    /// #12078: the <c>log_error_verbosity</c> <see cref="TryReadPgLogUsesCsvlogAsync"/> returns when its connection fails: the
    /// cached setting when asked for and the csvlog answer is false, else <see cref="PgLogErrorVerbosity.Unknown"/>.
    /// </summary>
    internal static PgLogErrorVerbosity PgLogErrorVerbosityWhenTheProbeFails(bool readErrorVerbosity, bool usesCsvlog, ServerRuntime server)
        => readErrorVerbosity && !usesCsvlog
            ? PgLogFormatCapability.CachedErrorVerbosity(ReadBinaryFileCacheKey(server))
            : PgLogErrorVerbosity.Unknown;

    /// <summary>
    /// #6143: every extension and schema in the database, plus each Aurora built-in in pg_catalog. The function
    /// pg_stat_statements ships is also returned from its schema, but only when <c>pg_depend</c> shows it belongs to the
    /// extension and the argument types match: anyone with CREATE can make a same-named function. search_path is pg_catalog.
    /// </summary>
    internal const string PgExtensionSchemasSql = @"SELECT 'extension'::text, e.extname::text, n.nspname::text, e.extversion::text
FROM pg_catalog.pg_extension AS e
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) e.extnamespace
UNION ALL
SELECT 'function'::text, p.proname::text, n.nspname::text, NULL::text
FROM pg_catalog.pg_proc AS p
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) p.pronamespace
WHERE p.proname::text OPERATOR(pg_catalog.=) ANY (@functions)
AND n.nspname OPERATOR(pg_catalog.=) 'pg_catalog'
UNION ALL
SELECT 'function'::text, p.proname::text, n.nspname::text, NULL::text
FROM pg_catalog.pg_extension AS x
JOIN pg_catalog.pg_depend AS d
  ON d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_extension'::pg_catalog.regclass
 AND d.refobjid OPERATOR(pg_catalog.=) x.oid
 AND d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_proc'::pg_catalog.regclass
 AND d.deptype OPERATOR(pg_catalog.=) 'e'
JOIN pg_catalog.pg_proc AS p
  ON p.oid OPERATOR(pg_catalog.=) d.objid
 AND p.pronamespace OPERATOR(pg_catalog.=) x.extnamespace
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) p.pronamespace
WHERE x.extname OPERATOR(pg_catalog.=) 'pg_stat_statements'
AND p.proname::text OPERATOR(pg_catalog.=) '" + CollectorContext.StatementsExtensionAuroraFunction + @"'
AND p.proname::text OPERATOR(pg_catalog.=) ANY (@functions)
AND pg_catalog.oidvectortypes(p.proargtypes) OPERATOR(pg_catalog.=) '" + CollectorContext.StatementsExtensionAuroraFunctionArguments + @"'
UNION ALL
SELECT 'member'::text, p.proname::text, n.nspname::text, NULL::text
FROM pg_catalog.pg_extension AS x
JOIN pg_catalog.pg_depend AS d
  ON d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_extension'::pg_catalog.regclass
 AND d.refobjid OPERATOR(pg_catalog.=) x.oid
 AND d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_proc'::pg_catalog.regclass
 AND d.deptype OPERATOR(pg_catalog.=) 'e'
JOIN pg_catalog.pg_proc AS p
  ON p.oid OPERATOR(pg_catalog.=) d.objid
 AND p.pronamespace OPERATOR(pg_catalog.=) x.extnamespace
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) p.pronamespace
WHERE x.extname OPERATOR(pg_catalog.=) 'pg_buffercache'
AND p.proname::text OPERATOR(pg_catalog.=) '" + PgBufferUsageCollector.SummaryFunction + "'";

    /// <summary>#6143: a catalog read of a handful of rows; the other connection-time reads beside it use 5 s too.</summary>
    internal const int PgExtensionSchemasTimeoutSeconds = 5;

    /// <summary>
    /// #6143: sets the extension and Aurora function schemas on the context for collectors that declare them, clearing first so
    /// a per-database loop never carries one database's answer into the next. Returns whether it read the catalog.
    /// <para>Not best-effort: a failed read throws, because a guessed schema could call a same-named object elsewhere.</para>
    /// </summary>
    internal static async ValueTask<bool> ResolvePgExtensionSchemasAsync(
        CollectorContext context,
        ICollectorSchemaInfo definition,
        DbConnection targetConnection,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        context.PgExtensionSchemas = null;
        context.PgExtensionVersions = null;
        context.PgExtensionMemberFunctions = null;
        context.PgFunctionSchemas = null;
        var readsFunctions = definition.ReadsAuroraFunctions && context.Target.IsAurora;
        if (definition.TargetEngine != CollectorTargetEngine.PostgreSql
            || (definition.RequiredPgExtensions.Count == 0 && !readsFunctions))
        {
            return false;
        }

        var schemas = new Dictionary<string, string>(StringComparer.Ordinal);
        var versions = new Dictionary<string, string>(StringComparer.Ordinal);
        var functions = new List<(string Function, string Schema)>();
        var members = new HashSet<string>(StringComparer.Ordinal);
        try
        {
            using var command = targetConnection.CreateCommand();
            command.CommandTimeout = PgExtensionSchemasTimeoutSeconds;
            command.CommandText = PerformanceMonitor.Collectors.PgOwnStatement.Mark(PgExtensionSchemasSql);
            var parameter = command.CreateParameter();
            parameter.ParameterName = "functions";
            parameter.Value = readsFunctions ? CollectorContext.AuroraFunctionNames.ToArray() : Array.Empty<string>();
            command.Parameters.Add(parameter);
            using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (string.Equals(reader.GetString(0), "extension", StringComparison.Ordinal))
                    {
                        schemas[reader.GetString(1)] = reader.GetString(2);
                        /* #6206: the extension's own catalog version, from the same read - no second probe. */
                        if (!reader.IsDBNull(3))
                        {
                            versions[reader.GetString(1)] = reader.GetString(3);
                        }
                    }
                    else if (string.Equals(reader.GetString(0), "member", StringComparison.Ordinal))
                    {
                        /* #9508: a function an extension itself owns, found in pg_proc on this connection. */
                        members.Add(reader.GetString(1));
                    }
                    else
                    {
                        functions.Add((reader.GetString(1), reader.GetString(2)));
                    }
                }
            }
        }
        catch (DbException ex)
        {
            logger?.LogDebug(ex, "Reading extension schemas for {Collector} did not succeed (#6143)", definition.Name);
            throw new InvalidOperationException(
                $"{definition.Name} did not run: reading the schema of each extension it uses from pg_catalog.pg_extension "
                + $"did not succeed, and the collector does not guess a schema. {ex.Message}",
                ex);
        }

        context.PgExtensionSchemas = schemas;
        context.PgExtensionVersions = versions;
        context.PgExtensionMemberFunctions = members;
        if (readsFunctions)
        {
            var statementsSchema = schemas.TryGetValue("pg_stat_statements", out var found) ? found : null;
            /* #6143: a function pg_proc did not show is called in pg_catalog. This read is fresh on every run, so the
               one function the extension ships is used from the extension's schema only while pg_depend shows it is a
               member there. */
            context.PgFunctionSchemas = CollectorContext.ChoosePgFunctionSchemas(functions, statementsSchema);
        }

        /* #6888: the read succeeded and a declared extension the query reads is not created in this database, so the query is
           not sent: it would fail with 42883 / 42P01, and PostgreSQL logs that into the MONITORED server's own log, where a DBA
           reads it as an error from the monitor. Raised as the same 42P01 so the worker's classification (PostgresFaultOutcome)
           records the same EXTENSION_MISSING outcome. A collector that runs without the extension (ReadsPgExtension false)
           keeps running. */
        foreach (var dependency in definition.RequiredPgExtensions)
        {
            if (!schemas.ContainsKey(dependency.ExtensionName) && definition.ReadsPgExtension(dependency, context))
            {
                throw new PostgresException(
                    $"extension \"{dependency.ExtensionName}\"{ExtensionNotCreatedTail}",
                    "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);
            }

            if (dependency.LoadedSetting is { } setting
                && definition.ReadsPgExtension(dependency, context)
                && !await PgSettingExistsAsync(targetConnection, setting, cancellationToken))
            {
                throw new PostgresException(
                    $"extension \"{dependency.ExtensionName}\"{CollectorRuntimePrecondition.LibraryNotLoadedText}",
                    "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);
            }
        }

        return true;
    }

    /// <summary>#13230: whether the server knows a setting. A name that is only written in postgresql.conf is not listed.</summary>
    internal const string PgSettingExistsSql =
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_settings AS s WHERE s.name OPERATOR(pg_catalog.=) @setting)";

    private static async Task<bool> PgSettingExistsAsync(DbConnection connection, string setting, CancellationToken cancellationToken)
    {
        using var command = connection.CreateCommand();
        command.CommandTimeout = PgExtensionSchemasTimeoutSeconds;
        command.CommandText = PerformanceMonitor.Collectors.PgOwnStatement.Mark(PgSettingExistsSql);
        var parameter = command.CreateParameter();
        parameter.ParameterName = "setting";
        parameter.Value = setting;
        command.Parameters.Add(parameter);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>#13230: whether <paramref name="ex"/> is the answer <see cref="ResolvePgExtensionSchemasAsync"/> raises for an
    /// extension that is created while its library is not loaded.</summary>
    internal static bool IsExtensionNotLoaded(PostgresException ex) =>
        ex.SqlState == PostgresErrorCodes.UndefinedTable
        && ex.MessageText.StartsWith("extension \"", StringComparison.Ordinal)
        && ex.MessageText.EndsWith(CollectorRuntimePrecondition.LibraryNotLoadedText, StringComparison.Ordinal);

    private const string ExtensionNotCreatedTail = " is not created in this database";

    /// <summary>
    /// #12103: whether <paramref name="ex"/> is the answer <see cref="ResolvePgExtensionSchemasAsync"/> raises for a database
    /// without a declared extension, as opposed to a failure of a statement that was sent. A per-database collector for an
    /// extension created in one database (pg_cron) raises it for every other database.
    /// </summary>
    internal static bool IsExtensionNotCreatedHere(Exception? ex) =>
        ex is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable } pg
        && pg.MessageText.StartsWith("extension \"", StringComparison.Ordinal)
        && pg.MessageText.EndsWith(ExtensionNotCreatedTail, StringComparison.Ordinal);

    /// <summary>
    /// #12103: the failure a per-database sweep keeps to classify when every database failed. The "extension is not created
    /// here" answer of the databases without pg_cron must not outrank the failure of the one that has it: a refused read in the
    /// cron database (42501, PERMISSIONS) would otherwise be recorded as EXTENSION_MISSING.
    /// </summary>
    internal static Exception PreferSentStatementFailure(Exception kept, Exception candidate) =>
        IsExtensionNotCreatedHere(kept) && !IsExtensionNotCreatedHere(candidate) ? candidate : kept;

    /// <summary>
    /// #4251: sets <see cref="CollectorContext.PgFileSettingsReadable"/> for <c>pg_server_config</c>, logging once per target
    /// when unreadable. Flag and log are gated on the target being Windows: only there is <c>pending_restart</c> stale, since
    /// on Unix forked backends inherit the reload.
    /// </summary>
    internal static async ValueTask ResolvePgFileSettingsReadableAsync(
        CollectorContext context,
        string collectorName,
        DbConnection targetConnection,
        ServerRuntime server,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        if (server.Target.Engine != CollectorTargetEngine.PostgreSql || collectorName != "pg_server_config")
        {
            return;
        }

        var targetKey = ReadBinaryFileCacheKey(server);
        var readable = await PgFileSettingsCapability.IsReadableAsync(targetConnection, targetKey, cancellationToken);
        PgFileSettingsCapability.TryGetCachedVerdict(targetKey, out _, out var isWindowsTarget);

        /* Windows-gated (H1(a) above): on a non-Windows target this stays false even when the grants ARE
           present, so PgServerConfigCollector.BuildQuery always keeps the plain query there — the enhanced
           one buys nothing when pending_restart is already correct without it. */
        context.PgFileSettingsReadable = readable && isWindowsTarget;

        if (isWindowsTarget && !readable && PgFileSettingsCapability.ShouldLogUnreadable(targetKey))
        {
            logger?.LogInformation(
                "[{Server}] pg_file_settings is not readable by the monitoring role (#4251), so pending_restart "
                + "is computed from pg_settings alone, which can read false on this Windows target for a "
                + "setting that changed and reloaded but is still pending a restart: a connection opened after "
                + "pg_reload_conf() reads pending_restart = false, and this collector opens a new connection "
                + "every cycle. Two grants fix it: GRANT SELECT ON pg_file_settings and GRANT EXECUTE ON "
                + "FUNCTION pg_show_all_file_settings() to the monitoring role. Both are superuser-only by "
                + "default for a reason: they show every line of every configuration file, including lines "
                + "that are not the running value (a superseded or misspelled primary_conninfo with its "
                + "password, for example) and each file's path — grant them only if that exposure is "
                + "acceptable for this role.",
                server.Config.DisplayName);
        }
    }

    /// <summary>
    /// The one place <see cref="PgReadBinaryFileCapability"/>'s cache key comes from (#4051). The helper that fills the cache,
    /// the one that reads it for the advisory note, and the one that drops a stale verdict all key through here, so none can
    /// drift to a different key and leave an invalidation that never hits.
    /// </summary>
    internal static string ReadBinaryFileCacheKey(ServerRuntime server) => server.StorageName;

    /// <summary>
    /// #4046 (#4051): drops the cached <see cref="PgReadBinaryFileCapability"/> verdict when a log-tail fault shows it stale:
    /// <list type="bullet">
    /// <item>A 22021 on the text route, whose message tells the operator to grant pg_read_binary_file.</item>
    /// <item>A 42501 while the verdict says granted: the grant was revoked or the login changed.</item>
    /// </list>
    /// The <see cref="PgCurrentLogFileCapability"/> verdict goes only on a 42501 naming pg_current_logfile (#12102). The
    /// verdict stays on a text-route 42501, on a 22021 for an encoding the binary route does not serve, and on a proven store
    /// write (#4051). Checks allocate nothing for a non-<see cref="PostgresException"/>: the caller also catches OOM.
    /// </summary>
    internal static void ForgetStaleReadBinaryFileVerdict(string collectorName, Exception ex, ServerRuntime server)
    {
        /* #12106: a 42501 on pg_write_stats that names pg_control_checkpoint while it was cached as granted means the grant was
           revoked since the check, so the next cycle re-probes instead of failing until the hour runs out. */
        if (ex is PostgresException { SqlState: "42501" } controlFault
            && collectorName == "pg_write_stats"
            && controlFault.MessageText.Contains("pg_control_checkpoint", StringComparison.Ordinal))
        {
            PgControlCheckpointCapability.InvalidateIfGranted(ReadBinaryFileCacheKey(server));
        }

        if (ex is not PostgresException pg
            || !ReadsPgServerLogTail(collectorName)
            || CollectorFaultCopyPhase.IsProvenStoreWrite(ex))
        {
            return;
        }

        var targetKey = ReadBinaryFileCacheKey(server);

        /* #12102: a 42501 that names pg_current_logfile while it was cached as granted means it was revoked since the
           check. A 42501 from pg_read_file or pg_read_binary_file says nothing about it, so a login with pg_monitor and
           no pg_read_file keeps its verdict instead of being re-probed every run. Only the function name is matched:
           it is an identifier the server inserts, so lc_messages does not translate it. */
        if (pg.SqlState == "42501"
            && pg.MessageText.Contains("pg_current_logfile", StringComparison.Ordinal))
        {
            PgCurrentLogFileCapability.InvalidateIfGranted(targetKey);
        }

        if ((pg.SqlState == "22021" && !PgReadBinaryFileCapability.IsCachedAsUnsupportedEncoding(targetKey))
            || (pg.SqlState == "42501" && PgReadBinaryFileCapability.TryGetCachedVerdict(targetKey, out var granted) && granted))
        {
            PgReadBinaryFileCapability.Invalidate(targetKey);
        }
    }

    /// <summary>
    /// #4251: drops a stale "readable" pg_file_settings verdict when pg_server_config's file-settings query is refused (42501:
    /// the grant was revoked, or the login changed, since the check), so the next cycle falls back to the pg_settings-only
    /// query. Otherwise every cycle would lose the whole pg_settings snapshot for up to
    /// <see cref="PgFileSettingsCapability.CacheTtl"/>, which <see cref="PgServerConfigCollector"/> must never do.
    /// </summary>
    internal static void ForgetStaleFileSettingsVerdict(string collectorName, Exception ex, ServerRuntime server)
    {
        if (ex is not PostgresException { SqlState: "42501" }
            || collectorName != "pg_server_config"
            || CollectorFaultCopyPhase.IsProvenStoreWrite(ex))
        {
            return;
        }

        var targetKey = ReadBinaryFileCacheKey(server);
        if (PgFileSettingsCapability.TryGetCachedVerdict(targetKey, out var readable, out _) && readable)
        {
            PgFileSettingsCapability.Invalidate(targetKey);
        }
    }
}
