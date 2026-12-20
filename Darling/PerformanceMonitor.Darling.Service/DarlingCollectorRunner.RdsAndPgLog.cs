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

    /* One ingestor for the process, so the resume marker survives between cycles - it is per-file and held in
       memory (#2538), and a fresh instance every cycle would silently re-read the same tail forever while looking
       like it was making progress. Each ingestor also saves its position to collect.collector_state after the rows
       it covers are stored, and restores it before a server's first read (#4708, RdsResumeStore), so a restart
       resumes instead of re-reading only the newest file's last lines. */
    private RdsPlanIngestor? _rdsPlans;

    /* A SEPARATE ingestor from _rdsPlans, deliberately: RdsLogSource's resume marker is consumed per
       (instance, file) on every read, so sharing one instance between plan capture and deadlock ingestion
       would starve whichever of the two runs second in a cycle. Each needs its own marker to independently
       read "the same bounded tail of the same file" - matching the pg_read_file route, where the two
       collectors' SQL queries already read that tail independently rather than sharing a cursor. */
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

    /* #9522: one cache of AWS answers for the four RDS readers, built beside the verifier and handed to each. The
       readers of one cycle ask AWS the same things about the same instance seconds apart: which instance is the
       writer, which log files it has, what the newest one holds past a marker, and its DbiResourceId. The first to
       ask calls AWS and the others read its answer. Each log reader still has its own ingestor and its own
       position, for the reason on _rdsDeadlocks above. A reader gets another's download only when its own position
       is the one that download was made from. */
    private readonly RdsLookupCache _rdsLookups = new();

    /* #5452: the assumed-role credentials of every server that names its own AWS role, one session per (role, external ID)
       however many servers share it. Built beside the verifier and handed to the four RDS readers; the allow list it checks
       is AwsRoleAllowlist.Current, which the worker sets at start. A server with no role never touches it. */
    private readonly Targets.AwsRoleCredentialCache _awsRoles;

    /// <summary>Drops the assumed-role sessions that no enabled server names any more (#5452). Called after each reload of the server list.</summary>
    internal void RetainAwsRoles(IEnumerable<Targets.AwsRoleKey> liveKeys) => _awsRoles.Retain(liveKeys);

    /// <summary>The role-credential cache the RDS readers use, for the tests (#5452).</summary>
    internal Targets.AwsRoleCredentialCache AwsRoles => _awsRoles;

    /// <summary>Forgets the endpoint verdicts and the fresh login held for <paramref name="serverId"/>: its definition changed.</summary>
    internal void ForgetRdsVerdicts(int serverId) => _rdsVerifier.ClearServer(serverId);

    /// <summary>
    /// #4708: where an RDS log ingestor keeps its positions across a restart - <c>collect.collector_state</c>, under
    /// the collector <paramref name="collectorName"/> and the keys the self-hosted tail already declares
    /// (<see cref="PgServerLogTail.ResumeStateKeys"/>), through this runner's own state helpers.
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
    /// <paramref name="result"/> with <see cref="PgServerLogTail.ForeignZoneLinesNote"/> merged into its host note
    /// when the run's definition recorded <see cref="PgServerLogTail.ForeignZoneLinesMeasurement"/> (#4046), so the
    /// row that carries the count also says what it counts and names the issue; otherwise <paramref name="result"/>
    /// unchanged. Host note, not the composed <see cref="CollectorRunResult.Note"/>, which would lose the count.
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
    /// <paramref name="result"/> with the resume notes of the stderr log tail merged into its host note for each
    /// resume measurement the run recorded above zero (#4699); otherwise unchanged. <paramref name="managedRoute"/> is
    /// true for an Aurora or RDS target, whose log comes through the AWS API: the two measurements it records get their
    /// own sentences (#4708) instead of the self-hosted ones, which describe a log directory and a 4 MB window.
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
    /// <paramref name="result"/> with <see cref="PgPlanCaptureCollector.ForgedCaptureNote"/> merged into its host
    /// note when the run's definition recorded <see cref="PgPlanCaptureCollector.ForgedCaptureMeasurement"/>
    /// (#4058 L1), following the exact pattern <see cref="WithForeignZoneLinesNote"/> sets above; otherwise
    /// <paramref name="result"/> unchanged.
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
    /// <paramref name="result"/> with <see cref="PgDeadlocksCollector.RaiseShapedDeadlocksSkippedNote"/> merged
    /// into its host note when the run's definition recorded
    /// <see cref="PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement"/> (#4058 item 1), following the
    /// exact pattern <see cref="WithForgedCaptureNote"/> sets above; otherwise <paramref name="result"/> unchanged.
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
    /// <paramref name="result"/> with <see cref="PgReadBinaryFileAdvisory.Sentence"/> merged into its host
    /// note when <paramref name="server"/> is still on the text route AND has not been noted inside
    /// <see cref="PgReadBinaryFileAdvisory.NoteInterval"/> (#4046); otherwise <paramref name="result"/>
    /// unchanged. The caller (<c>DarlingWorker.RunOneAsync</c>) gates this to <c>pg_log_events</c> only, so a
    /// target gets one note a day rather than whichever of the three log-tail collectors happens to run and
    /// win the gate. Reads <see cref="PgReadBinaryFileCapability"/>'s cache rather than probing again — the
    /// server-scoped path already resolved it for this exact target this cycle, for every collector that
    /// reads <see cref="PgServerLogTail"/>. A managed target was never entered into that cache at all (it reaches
    /// its log through the RDS API, never through <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/>), so
    /// <c>TryGetCachedVerdict</c> answers false for it and this never fires there. It answers false for a
    /// database that is neither UTF8 nor SQL_ASCII too, where the grant would change nothing (#4051 review L4).
    /// It takes the <see cref="ServerRuntime"/> rather than a key, like the other two cache helpers, so all three
    /// key the cache the same way (#4051 round-2 review).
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
    /// Plan capture for Aurora and RDS, where the log is only reachable through the AWS API (#2538).
    ///
    /// <para>Reported as a normal <see cref="CollectorRunResult"/> so the cycle accounts for it exactly like
    /// a collector: same <c>collection_log</c> row, same rows-collected number, same health surface. The
    /// TRANSPORT differs; the bookkeeping should not, or an operator would have to know which route a
    /// target used before they could read its collection history.</para>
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
            outcome.ForgedCaptures, filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsPlanLogNotReachedNote, RdsPlanLogEmptyNote));
    }

    /// <summary>
    /// How one AWS-API collector run is booked (#9523): <paramref name="storeMs"/>, the time its store calls took
    /// (<see cref="RdsIngestOutcome.StoreMs"/>, plus the readiness read for plan capture), is
    /// <c>storage_duration_ms</c>, and the rest of <paramref name="runMs"/> is <c>sql_duration_ms</c>. The two add up
    /// to the run.
    ///
    /// <para><b>The rest is the fetch.</b> It is the target's <c>log_timezone</c> and <c>log_destination</c> reads, the
    /// endpoint check, the AWS calls (the RDS log listing and download, or Performance Insights) and the parse of
    /// what came back. That is what <c>sql_duration_ms</c> holds for every other collector: the time to get the
    /// target's data, on whatever transport reaches it. <c>collect.collector_cost</c> has the same two columns, so
    /// its <c>total_storage_ms</c> for these four collectors is the store's own time. A whole run booked as storage
    /// time makes a store read as slow when the time is spent waiting on AWS, which on a cycle with nothing to
    /// store is nearly all of it.</para>
    ///
    /// <para>The store time is the measured term and the fetch is the remainder, so nothing is counted twice and no
    /// part of the run is left out. It is clamped to the run because the two are read from separate clocks.</para>
    /// </summary>
    internal static (long SqlMs, long StorageMs) RdsRunPhases(long runMs, long storeMs)
    {
        var run = Math.Max(0, runMs);
        var storage = Math.Clamp(storeMs, 0, run);

        return (run - storage, storage);
    }

    /// <summary>
    /// #8982: how far back the newest <c>library_loaded</c> readiness row may be and still decide a plan-capture run.
    /// Readiness runs hourly, so two days is many rows; a row older than that means readiness has stopped running
    /// for this target, and a verdict nobody is refreshing must not keep plan capture switched off. The same
    /// two days <c>PgTargetFactCollector.PlanStateLookbackDays</c> reads this facet over.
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
    /// #8982: the stand-down sentence for <c>pg_plan_capture</c> when the target's newest <c>library_loaded</c>
    /// readiness row (inside <see cref="AutoExplainReadinessLookback"/>) says <c>auto_explain</c> is NOT loaded, or
    /// null to run as before. Null for no row, a NULL verdict (unknown, not false), a TRUE verdict, and a failed
    /// store read, which fails toward today's behaviour the way <see cref="GetCollectorStateAsync"/> does. Nothing is
    /// cached here: each run reads the stored row, so the first run after readiness sees the library loaded
    /// downloads again.
    /// </summary>
    internal async Task<string?> AutoExplainNotLoadedReasonAsync(int serverId, CancellationToken cancellationToken)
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

            return AutoExplainNotLoadedSentence(observed, detail, checkedAt);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "Reading plan-capture readiness for server {ServerId} failed; pg_plan_capture runs as before", serverId);
            return null;
        }
    }

    /// <summary>#8982: the stored stand-down sentence: what readiness saw, its remedy, and when capture resumes.</summary>
    internal static string AutoExplainNotLoadedSentence(string? observed, string? detail, DateTime checkedAtUtc)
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

        sb.Append("The RDS log was not downloaded this run. Plan capture resumes on the first run after the readiness ");
        sb.Append("check sees auto_explain loaded. This is a setup step, not 'no new plans'.");
        return sb.ToString();
    }

    /// <summary>
    /// Deadlock capture for Aurora and RDS, where the log is only reachable through the AWS API — the
    /// dispatch this collector was missing (it dispatched unconditionally to the <c>pg_read_file</c> route
    /// even against a managed target, which has no filesystem to read; a 100% failure across the whole
    /// Aurora fleet, since no grant fixes what does not exist there). Mirrors
    /// <see cref="IngestRdsPlansAsync"/> exactly, including how the run is booked (<see cref="RdsRunPhases"/>).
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
            filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsDeadlockLogNotReachedNote, RdsDeadlockLogEmptyNote));
    }

    /// <summary>
    /// #4046 part 1b: the managed route's own read of <c>log_timezone</c>, over a throwaway connection to
    /// the target — the RDS ingestors reach the log through the AWS API, not SQL, so they carry no target
    /// connection of their own. False (today's refusal on a foreign-zone line) when the setting cannot be
    /// read, matching the self-hosted route's NULL-column fallback in <see cref="PgServerLogTail.LogTimezoneIsUtc"/>.
    /// </summary>
    private async Task<(bool IsUtc, PgLogZoneCheck? ZoneCheck)> TryReadLogTimezoneAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        try
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await connection.OpenAsync(cancellationToken);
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
    /// #4051 round-2 review, L-2: the level for a failed <c>log_timezone</c> read on <paramref name="serverId"/>.
    /// Warning for the first failure, and again once <see cref="LogTimezoneReadWarningInterval"/> has passed since
    /// the last Warning. Debug in between. A read that fails every cycle stays visible, without a stack trace on
    /// every cycle (576 a day per managed target). The Warning is recorded on the same call that returns it.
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
    /// <see cref="PgServerLogTail.LogTimezoneSql"/> is an expression the self-hosted readers select beside the
    /// tail, so on its own it needs the SELECT. Without it every call failed with 42601 and part 1b never took
    /// effect on an RDS or Aurora target (#4051 review H1).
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
    /// How a log reader proves the time of lines stamped in a named local zone (#6866): a connection of its own to the
    /// target, because the log read holds the main one open while it parses, running <see cref="PgLogNamedZone"/>'s one
    /// batched statement with the command timeout the log tail read uses (<see cref="CommandTimeoutSeconds"/>). The
    /// pool makes the extra connection cheap, and the read only happens when a named zone has stamps to prove.
    /// </summary>
    internal static PgLogZoneResolver CreatePgLogZoneResolver(ServerRuntime server) =>
        async (setting, pairs, cancellationToken) =>
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await connection.OpenAsync(cancellationToken);
            return await PgLogNamedZone.ResolveAsync(connection, setting, pairs, CommandTimeoutSeconds, cancellationToken);
        };

    /// <summary>#4046 part 1b: the managed route's foreign-zone count, on a throwaway context so the RDS ingest
    /// path can report it the same way <see cref="PgServerLogTail.MeasureForeignZoneLines"/> does for the
    /// self-hosted collectors.</summary>
    private IReadOnlyList<CollectorMeasurement> MeasurementsFor(
        ServerRuntime server, int foreignZoneLines, int csvRecordsDiscarded = 0, int forgedCaptures = 0,
        int raiseShapedSkipped = 0, int filesSkipped = 0, bool resumeFileMissing = false, int slowStatementsDropped = 0)
    {
        if (foreignZoneLines <= 0 && csvRecordsDiscarded <= 0 && forgedCaptures <= 0 && raiseShapedSkipped <= 0
            && filesSkipped <= 0 && !resumeFileMissing && slowStatementsDropped <= 0)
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

        /* #4053 part c3: the RDS plan ingestor's own forged-capture count, same measurement label the
           self-hosted PgPlanCaptureCollector.ReadCsvAsync/ReadAsync record for their own forged skips
           (ForgedCaptureMeasurement), reported only when > 0. DarlingWorker's WithForgedCaptureNote reads
           this label off any collector's measurements, so this alone is what attaches the sentence to the
           managed route's row. */
        if (forgedCaptures > 0)
        {
            context.Measure(PgPlanCaptureCollector.ForgedCaptureMeasurement, forgedCaptures);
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

    /// <summary>
    /// #4708: the managed route's log-resume disclosures, under the labels the self-hosted tail records for the same
    /// two facts (<see cref="PgServerLogTail.FilesSkippedByRotationMeasurement"/> and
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
    /// Classified log events for Aurora and RDS Postgres, read from the RDS log API (#3601) — the managed
    /// half of the log-event pipeline, dispatched where <c>pg_log_events</c>' <c>pg_read_file</c> route
    /// cannot run. Same shape, same outcome vocabulary and same note pair as
    /// <see cref="IngestRdsDeadlocksAsync"/>; the classifier it feeds is the one the self-hosted collector
    /// feeds, so the two transports store identical rows for identical text.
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

        /* #4053 part c1: the same target-configuration read the self-hosted pg_read_file route makes through
           ResolvePgReadBinaryFileGrantAsync, on the managed route's own throwaway connection for the same reason
           TryReadLogTimezoneIsUtcAsync above needs one — this ingestor reaches the log through the AWS API, not
           SQL, so it carries no target connection of its own to probe with. Cached the same hour by
           PgLogFormatCapability itself, keyed the same way as the binary-file grant (ReadBinaryFileCacheKey), so
           this is a cache hit on every cycle but the first and the one after a switch. */
        /* #12075: the same read also answers the target's log_error_verbosity, which the stderr route reads its SQLSTATE
           fronts by. */
        var (pgLogUsesCsvlog, logErrorVerbosity) = await TryReadPgLogUsesCsvlogAsync(server, cancellationToken, readErrorVerbosity: true);

        var outcome = await rdsLogEvents.IngestAsync(
            server.ServerId, server.StorageName, host, logTimezoneIsUtc, pgLogUsesCsvlog, server.ConnectionString, server.Config.AwsRoleKey, zoneCheck,
            logErrorVerbosity, cancellationToken);

        /* #12078: entries read in the other format than the setting names make the next cycle ask the target again. */
        ForgetPgLogErrorVerbosityIfReread(outcome.ErrorVerbosityReread, server);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        var measurements = MeasurementsFor(server, outcome.ForeignZoneLines, outcome.CsvRecordsDiscarded,
            filesSkipped: outcome.FilesSkipped, resumeFileMissing: outcome.ResumeFileMissing,
            slowStatementsDropped: outcome.SlowStatementsDropped);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, measurements,
            RdsIngestNote(outcome, RdsLogEventsNotReachedNote, RdsLogEventsEmptyNote));
    }

    /// <summary>
    /// #4053 part c1: whether this target's <c>log_destination</c> includes <c>csvlog</c>, read the same way
    /// <see cref="TryReadLogTimezoneIsUtcAsync"/> reads <c>log_timezone</c> — over a throwaway connection, since
    /// the RDS ingestors carry none of their own.
    ///
    /// <para>#4053 review round 1 (item 5): on a probe failure, this returns the LAST GOOD verdict this
    /// runner saw for the server (<see cref="_lastPgLogUsesCsvlogVerdict"/>), not a hardcoded false. False
    /// used to be the fallback unconditionally, which is right for a target this runner has never read
    /// successfully — today's stderr route, unchanged — but wrong for one it already knows is on csvlog:
    /// flipping that verdict on a transient connection blip would make the ingestor read the stderr file
    /// from ITS OWN marker and re-store rows the csvlog route already committed under different text. The
    /// throttled Warning-then-Debug logging (#4051 round-2 review, L-2) is unchanged: a target whose probe
    /// fails every cycle still logs once loudly and then quietly, on its own <see cref="_pgLogUsesCsvlogReadWarnedUtc"/>
    /// throttle.</para>
    /// </summary>
    /// <param name="readErrorVerbosity">#12075: also read the target's <c>log_error_verbosity</c> on this connection, from the
    /// cache entry the csvlog answer lives in, unless that answer is true (#12078). A read that fails, or is not asked for,
    /// is <see cref="PgLogErrorVerbosity.Unknown"/>, and never changes the csvlog answer. When the connection or the format probe
    /// fails, a stderr answer keeps the cached setting, if the entry holds one.</param>
    private async Task<(bool UsesCsvlog, PgLogErrorVerbosity ErrorVerbosity)> TryReadPgLogUsesCsvlogAsync(
        ServerRuntime server, CancellationToken cancellationToken, bool readErrorVerbosity = false)
    {
        try
        {
            var provider = TargetProviders.For(server.Target);
            await using var connection = provider.CreateConnection(server.ConnectionString);
            await connection.OpenAsync(cancellationToken);
            var usesCsvlog = await PgLogFormatCapability.IsCsvlogEnabledAsync(
                connection, ReadBinaryFileCacheKey(server), cancellationToken);

            /* #12078: a csvlog route reads no stderr text, so nothing reads the verbosity there. */
            var errorVerbosity = readErrorVerbosity && !usesCsvlog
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

            /* #4053 review round 1 (item 5): the last good verdict this runner saw for this server, not a
               hardcoded false. A connection or probe failure flipping a known-csvlog target to false would
               make the ingestor read the stderr file from ITS marker instead, re-storing rows the csvlog
               route already committed under different text. A target this runner has never successfully
               probed has no last-good verdict to fall back to, so false (today's stderr route, unchanged) is
               still the answer for first contact — the one case this dictionary cannot help with, because
               there is nothing yet to remember. */
            if (_lastPgLogUsesCsvlogVerdict.TryGetValue(server.ServerId, out var fallback))
            {
                return (fallback, PgLogErrorVerbosityWhenTheProbeFails(readErrorVerbosity, fallback, server));
            }
            return (false, PgLogErrorVerbosityWhenTheProbeFails(readErrorVerbosity, false, server));
        }
    }

    /* #12337 security review: no redirect is followed (the management endpoint never legitimately redirects a metrics read) and the answer is capped
       at MaxResponseBytes. DarlingCloudIdentityProbe caps at 257 bytes, far under a metrics answer, so this cap is 4 MiB. */
    private static readonly System.Net.Http.HttpClient AzureMonitorHttp = new(new System.Net.Http.SocketsHttpHandler { AllowAutoRedirect = false })
    {
        Timeout = Targets.AzureMonitorCpuIngestor.RequestTimeout,
        MaxResponseContentBufferSize = Targets.AzureMonitorCpuIngestor.MaxResponseBytes,
    };

    private Targets.AzureMonitorCpuIngestor? _azureCpu;

    internal Targets.AzureMonitorCpuIngestor PublishedAzureCpuIngestor()
        => LazyInitializer.EnsureInitialized(ref _azureCpu, () => new Targets.AzureMonitorCpuIngestor(
            _postgres, AzureMonitorHttp, () => Targets.AzureMonitorCredentials.Current.Get(), _logger));

    /// <summary>#12299: hands this runner the Azure Monitor ingestor <see cref="PublishedAzureCpuIngestor"/> returns, so a test can run the worker's dispatch over a fake handler and credential.</summary>
    internal void UseAzureCpuIngestorForTests(Targets.AzureMonitorCpuIngestor ingestor) => Volatile.Write(ref _azureCpu, ingestor);

    /// <summary>
    /// Instance CPU for Aurora and RDS Postgres, read from the AWS Performance Insights API (#2719) — the
    /// third "reach the target a different way" collector alongside <see cref="IngestRdsPlansAsync"/> and
    /// <see cref="IngestRdsDeadlocksAsync"/>, and unlike either of those, the ONLY route: PostgreSQL exposes
    /// no instance-level CPU signal at all, so there is no <c>pg_read_file</c>-style fallback for a
    /// self-hosted target to fall back to (see <see cref="PgCpuUtilizationCollector"/>'s doc comment).
    /// Reported as a normal <see cref="CollectorRunResult"/> for the same reason the other two are.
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

        var rdsCpu = PublishedRdsCpuIngestor();

        var outcome = await rdsCpu.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        /* #9523: booked the way the three log ingests are. The watermark read and the COPY are storage time, and
           the Describe calls and the Performance Insights call are the fetch. */
        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, PiCpuNotReachedNote, PiCpuEmptyNote));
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

        var outcome = await ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, PiWaitsNotReachedNote, PiWaitsEmptyNote));
    }

    /// <summary>
    /// The control-plane events of an Aurora or RDS PostgreSQL target, read from RDS <c>DescribeEvents</c> (#12056). The only route:
    /// a failover or a restart is not visible from a database connection. Dispatched for every PostgreSQL target, and the collector's
    /// own gate (<see cref="PgInstanceEventsCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceEventsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var ingestor = PublishedRdsEventsIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        var outcome = await ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, RdsEventsNotReachedNote, RdsEventsEmptyNote));
    }

    private RdsInstanceMetricsIngestor? _rdsMetrics;

    internal RdsInstanceMetricsIngestor PublishedRdsMetricsIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsMetrics, () => new RdsInstanceMetricsIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, roles: _awsRoles));

    /// <summary>#12056: hands this runner the signals ingestor <see cref="PublishedRdsMetricsIngestor"/> returns, so a test can run the worker's dispatch over a fake CloudWatch client.</summary>
    internal void UseRdsMetricsIngestorForTests(RdsInstanceMetricsIngestor ingestor) => Volatile.Write(ref _rdsMetrics, ingestor);

    /// <summary>
    /// The CloudWatch instance signals of an Aurora or RDS target (#12056): the newest datapoint of free local storage, serverless
    /// capacity, replica lag and billed volume I/O. The only route, and the collector's own gate
    /// (<see cref="PgInstanceMetricsCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceMetricsAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var ingestor = PublishedRdsMetricsIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        var outcome = await ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, RdsMetricsNotReachedNote, RdsMetricsEmptyNote));
    }

    private RdsInstanceClusterIngestor? _rdsCluster;

    internal RdsInstanceClusterIngestor PublishedRdsClusterIngestor()
        => LazyInitializer.EnsureInitialized(ref _rdsCluster, () => new RdsInstanceClusterIngestor(_postgres, logger: _logger, verifier: _rdsVerifier, roles: _awsRoles));

    /// <summary>#12056: hands this runner the cluster ingestor <see cref="PublishedRdsClusterIngestor"/> returns, so a test can run the worker's dispatch over a fake RDS client.</summary>
    internal void UseRdsClusterIngestorForTests(RdsInstanceClusterIngestor ingestor) => Volatile.Write(ref _rdsCluster, ingestor);

    /// <summary>
    /// The cluster shape and pending maintenance of an Aurora or RDS target (#12056): the members with their roles and parameter group
    /// status, and the maintenance actions AWS has queued. The only route, and the collector's own gate
    /// (<see cref="PgInstanceClusterCollector.AppliesTo"/>) keeps a stock server from reaching it.
    /// </summary>
    public async Task<CollectorRunResult> IngestPgInstanceClusterAsync(
        ServerRuntime server, CancellationToken cancellationToken)
    {
        var ingestor = PublishedRdsClusterIngestor();

        var host = new NpgsqlConnectionStringBuilder(server.ConnectionString).Host ?? string.Empty;

        var started = Stopwatch.GetTimestamp();

        var outcome = await ingestor.IngestAsync(
            server.ServerId, server.StorageName, host, server.ConnectionString, server.Config.AwsRoleKey, cancellationToken);

        var (sqlMs, storageMs) = RdsRunPhases((long)Stopwatch.GetElapsedTime(started).TotalMilliseconds, outcome.StoreMs);

        return new CollectorRunResult(outcome.Rows, sqlMs, storageMs, CollectorContext.NoMeasurements,
            RdsIngestNote(outcome, RdsClusterNotReachedNote, RdsClusterEmptyNote));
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

    /* ── #3017: the notes an AWS-API ingest cycle leaves in collection_log ──────────────────────────────
       Six constants, in pairs, because the two members of each pair are the whole point: one says the
       source was read and held nothing, the other says the source was never asked. Before this there was
       one sentence per collector and it was the first of the two, stamped on both outcomes — a claim about
       the contents of a log nobody opened.

       Named constants rather than inline strings so RdsIngestNote can be pinned without a store or an AWS
       client, and so the pair for each collector can be asserted DIFFERENT — the failure mode of a fix like
       this is the two arms converging back onto one sentence during a later edit, which no compiler
       notices.

       No host is interpolated into any of them. collection_log is read by operators and shipped in support
       bundles, and the fact worth recording is the KIND of target, not its name. */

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
    /// The <c>collection_log</c> note for one AWS-API ingest cycle (#3017) — the three-way rendering the
    /// bare row count could not express.
    ///
    /// <para><b>Not reached is asked FIRST and answers on its own.</b> A cycle that never made an AWS call
    /// knows nothing about the source, so <paramref name="nothingNewNote"/> — which is a claim about what
    /// the source held — must not be reachable from it. That ordering is the fix; the rest is unchanged
    /// behaviour.</para>
    ///
    /// <para><b>A productive cycle still leaves no note</b>, exactly as before: the rows themselves are the
    /// statement, and a note on every successful cycle would fill the column an operator scans for the
    /// unusual.</para>
    ///
    /// <para>Pure and <c>internal static</c> so the three-way decision can be pinned directly, with no
    /// store, no <c>ServerRuntime</c> and no AWS client — the shape #2633's own pins already use for this
    /// family.</para>
    /// </summary>
    internal static string? RdsIngestNote(RdsIngestOutcome outcome, string notReachedNote, string nothingNewNote) =>
        !outcome.SourceReached ? notReachedNote
        : outcome.Rows == 0 ? nothingNewNote
        : null;

    /// <summary>
    /// The per-database phase line for a database that FAULTED (#2896) — the case the #2855 split was added
    /// to attribute and the one case it could not print, because its only log site sat on the success path
    /// past the flush.
    ///
    /// <para><b>One method rather than two call sites</b> because both fault arms need it and the three
    /// things that are easy to get wrong here are all decided once inside it: the null test, the read-once
    /// rule, and the gate. A copy in each arm is how the budget arm and the generic arm would drift, and a
    /// drifted decomposition is worse than an absent one — it still looks precise.</para>
    ///
    /// <para><b>The gate is the flag, and that is sufficient here rather than merely conventional.</b>
    /// <c>PerDatabasePhasesMeasured</c> is set only from the connect's <c>finally</c>, which is downstream of
    /// both the per-iteration clear and the stopwatch, so a true flag implies the stamps are this database's
    /// own AND that the slice was started. A false flag means the fault landed before the connect — the
    /// watermark read, the adaptive shrink's store write, <c>BuildQuery</c> — where there is no split to
    /// print and no parent to print it against, and nothing is the honest answer.</para>
    ///
    /// <para><b>The stopwatch is read exactly once</b>, the #2472 rule this path already carries on its
    /// success side. It is still running in the handler, so a second read a few statements later returns a
    /// larger number: the gate and the line would then disagree about the parent, the residual would have
    /// been computed against the smaller one, and the printed terms would not sum to the printed total. A
    /// line that does not add up is the one outcome worse than no line.</para>
    ///
    /// <para><b>Same decomposition substring as the success line</b>, deliberately. These lines are parsed
    /// by tooling outside this repo (#2811/#2851), so a fault split an existing parser already matches beats
    /// a second shape it has to learn. Only the tail differs, and it has to: there are no rows and there was
    /// no flush, so borrowing the success tail would print <c>(0 rows, pg:0ms)</c> and make a failed database
    /// read as a quiet one.</para>
    ///
    /// <para><b>The level is the caller's</b>, not this method's. The budget arm is a Warning because a
    /// collector that could not finish is not routine; the generic arm is Debug because one database being
    /// offline or mid-restore is. A phase line louder than the error it decomposes would put a timing on the
    /// default log with no reason beside it.</para>
    ///
    /// <para>Nothing here is persisted and nothing here is read back — a per-database split is N:1 against
    /// <c>collection_log</c> and shaping that is the open decision in #2860. <c>internal</c> only so the pin
    /// can call the shipped method instead of asserting on its source text.</para>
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
    /// The three collectors that open <see cref="PgServerLogTail.TailCteSql"/> (#4046 part 1c) — the set
    /// eligible for the <see cref="PgReadBinaryFileCapability"/> check and the binary route, and the same
    /// set <c>ReadsServerLogWithPgReadFile</c> in <c>DarlingWorker</c> names for the fault message, kept as
    /// its own copy here rather than shared across the two classes' current visibility boundary.
    /// </summary>
    private static bool ReadsPgServerLogTail(string collectorName) =>
        collectorName is "pg_log_events" or "pg_deadlocks" or "pg_plan_capture";

    /// <summary>
    /// #12106: sets <see cref="CollectorContext.PgControlCheckpointGranted"/> for <c>pg_write_stats</c> on a PostgreSQL target from
    /// <see cref="PgControlCheckpointCapability"/> (its own hourly cache), and leaves every other collector with no round trip. Aurora
    /// is never asked, since the collector sends no timeline column there.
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
    /// #4046 part 1c: sets <see cref="CollectorContext.PgReadBinaryFileGranted"/> for a PostgreSQL log-tail
    /// collector from <see cref="PgReadBinaryFileCapability"/> (its own hourly cache), and leaves every other
    /// collector on the default text route with no round trip. Its own method so the gate is testable; the
    /// server-scoped path that calls it needs a live target.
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

        /* #4053 parts a1b, b1 and b2: the collectors in RoutedCollectors read the csvlog tail once this is on (each
           collector's own change is in its collector file). Checked on the same
           connection, before BuildQuery decides which tail this collector opens with, the same shape as the
           grant check just above. RoutedCollectors (#4053 review L1 round 2) is the single source for this
           set, shared with the invalidation arms in DarlingWorker, so the probe and the drop can never
           disagree about which collectors this cache answers for. */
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
    /// #12075: sets <see cref="CollectorContext.PgLogErrorVerbosity"/> for <c>pg_log_events</c>, the one collector whose
    /// stderr reader takes the setting. It rides the format probe's cache entry (<see cref="PgLogFormatCapability"/>), so it
    /// runs after <see cref="ResolvePgReadBinaryFileGrantAsync"/> on the same connection and costs one more statement per
    /// cache miss. A read that failed is asked again on the next cycle. So is a value that was forgotten
    /// (<see cref="ForgetPgLogErrorVerbosityIfReread"/>), at most once in the cache's lifetime. A target that routes to csvlog
    /// or jsonlog sends nothing and stays <see cref="PgLogErrorVerbosity.Unknown"/> (#12078), since only the stderr reader reads
    /// it. Its own method, so the grant resolver sends only its own statements.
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
    /// #12078: when a stderr read reported that its entries were in the other format than the verbosity it was given names
    /// (<see cref="CollectorContext.PgLogErrorVerbosityReread"/> on the file route, <see cref="RdsIngestOutcome.ErrorVerbosityReread"/>
    /// on the managed route), forgets the target's cached <c>log_error_verbosity</c>, so the next cycle asks the server again,
    /// at most once in the cache's lifetime. Nothing else in the cache entry changes. Its own method, so both routes forget
    /// the same way and a test can call it.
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
    /// cached setting when the caller asked for it and the csvlog answer it returns is false, else
    /// <see cref="PgLogErrorVerbosity.Unknown"/>. Reads the cache only.
    /// </summary>
    internal static PgLogErrorVerbosity PgLogErrorVerbosityWhenTheProbeFails(bool readErrorVerbosity, bool usesCsvlog, ServerRuntime server)
        => readErrorVerbosity && !usesCsvlog
            ? PgLogFormatCapability.CachedErrorVerbosity(ReadBinaryFileCacheKey(server))
            : PgLogErrorVerbosity.Unknown;

    /// <summary>
    /// #6143: every extension in the connected database and the schema it was created in, then each Aurora built-in
    /// function (<see cref="CollectorContext.AuroraFunctionNames"/>) found in pg_catalog. The one function the
    /// pg_stat_statements extension ships (<see cref="CollectorContext.StatementsExtensionAuroraFunction"/>) is also
    /// returned from the schema the extension was created in, but only when <c>pg_depend</c> shows it is a member of
    /// that extension and its argument types are the ones the collector calls it with: anyone with CREATE on that schema
    /// can make a function of the same name there. No other schema is read, and
    /// <see cref="CollectorContext.ChoosePgFunctionSchemas"/> checks the same rule again. Run on the monitoring
    /// connection, whose search_path is pinned to pg_catalog; every relation and operator is named by schema all the same.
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
    /// #6143: sets <see cref="CollectorContext.PgExtensionSchemas"/> (and, on Aurora,
    /// <see cref="CollectorContext.PgFunctionSchemas"/>) from <paramref name="targetConnection"/>, for a PostgreSQL
    /// collector that declares an extension it reads (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>) or calls
    /// Aurora built-ins (<see cref="ICollectorSchemaInfo.ReadsAuroraFunctions"/>), so its SQL names each object by the
    /// schema it is in. Clears both first, so a per-database loop never carries one database's answer into the next.
    /// Returns whether it read the catalog.
    /// <para>Not best-effort: when the read itself fails or times out, this throws, and the run (on the per-database
    /// path, that database) fails with a message that says so. Guessing a schema instead could send the collector's SQL
    /// to a same-named object in the guessed schema.</para>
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

        /* #6888: the read above succeeded and a declared extension the query reads is not created in this database, so
           the answer is already known and the query is not sent. Sending it would fail with 42883 / 42P01, which the host
           classifies as a missing extension, and PostgreSQL writes that failure into the MONITORED server's own log, where
           a DBA reads it as an error from the monitor. Raised as the same 42P01 the query would have raised, so the
           worker's classification (PostgresFaultOutcome) records the same EXTENSION_MISSING outcome with the same advice,
           on the server-scoped path and, stamped with the database, on the per-database path. A failed read threw above
           and still fails the run. A collector that runs without the extension on this target (ReadsPgExtension false)
           keeps running. */
        foreach (var dependency in definition.RequiredPgExtensions)
        {
            if (!schemas.ContainsKey(dependency.ExtensionName) && definition.ReadsPgExtension(dependency, context))
            {
                throw new PostgresException(
                    $"extension \"{dependency.ExtensionName}\"{ExtensionNotCreatedTail}",
                    "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);
            }
        }

        return true;
    }

    private const string ExtensionNotCreatedTail = " is not created in this database";

    /// <summary>
    /// #12103: whether <paramref name="ex"/> is the answer <see cref="ResolvePgExtensionSchemasAsync"/> raises for a database that does not have a declared extension
    /// created, as opposed to a failure of a statement that was sent. A per-database collector for an extension created in one database (pg_cron) raises it for every
    /// other database.
    /// </summary>
    internal static bool IsExtensionNotCreatedHere(Exception? ex) =>
        ex is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable } pg
        && pg.MessageText.StartsWith("extension \"", StringComparison.Ordinal)
        && pg.MessageText.EndsWith(ExtensionNotCreatedTail, StringComparison.Ordinal);

    /// <summary>
    /// #12103: the failure a per-database sweep keeps to classify when every database failed. The "extension is not created here" answer of the databases that do not
    /// have pg_cron must not outrank the failure of the one that has it: with the keep-the-first rule, a refused read in the cron database (42501, which records PERMISSIONS
    /// and names the grants) was recorded as EXTENSION_MISSING whenever any other database was enumerated before it.
    /// </summary>
    internal static Exception PreferSentStatementFailure(Exception kept, Exception candidate) =>
        IsExtensionNotCreatedHere(kept) && !IsExtensionNotCreatedHere(candidate) ? candidate : kept;

    /// <summary>
    /// #4251: sets <see cref="CollectorContext.PgFileSettingsReadable"/> for <c>pg_server_config</c> from
    /// <see cref="PgFileSettingsCapability"/> (its own hourly cache), and leaves every other collector
    /// untouched — pg_file_settings only matters to this one read. Its own method, the
    /// <see cref="ResolvePgReadBinaryFileGrantAsync"/> shape, so the gate is testable without a live target.
    /// Logs ONCE per target at Information when the view turns out to be unreadable
    /// (<see cref="PgFileSettingsCapability.ShouldLogUnreadable"/>) rather than on every cycle the fallback
    /// query runs — the collector itself keeps collecting <c>pg_settings</c> either way, so this is
    /// informational, never a fault.
    ///
    /// <para><b>#4251 round-1 review, H1(a).</b> Both <see cref="CollectorContext.PgFileSettingsReadable"/>
    /// and the log line are gated on the SAME probe's Windows fact, not merely on the grant. By PostgreSQL's
    /// process model the stale <c>pending_restart</c> this capability exists to fix only happens on Windows:
    /// on Unix the postmaster itself applies the reload and every backend it forks inherits the flag, so
    /// <c>pg_settings</c> alone is already correct there, granting these two objects fixes nothing, and the
    /// collector keeps today's plain query and stays silent — asking an operator to widen the role for no
    /// gain would be the wrong trade on every non-Windows target, which is most of them (Linux, RDS, Aurora,
    /// Azure, Cloud SQL).</para>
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
    /// The one place <see cref="PgReadBinaryFileCapability"/>'s cache key comes from (#4051 round-2 review). The
    /// helper that fills the cache, the one that reads it for the advisory note, and the one that drops a stale
    /// verdict all take the <see cref="ServerRuntime"/> and key through here. None of them can drift to a
    /// different key and leave an invalidation that never hits.
    /// </summary>
    internal static string ReadBinaryFileCacheKey(ServerRuntime server) => server.StorageName;

    /// <summary>
    /// #4046 part 1c (#4051 review L1): drops <paramref name="targetKey"/>'s cached
    /// <see cref="PgReadBinaryFileCapability"/> verdict when a log-tail collector's fault says it is stale, so the
    /// next cycle re-checks instead of waiting out the hour.
    /// <list type="bullet">
    /// <item>A 22021 is the text route meeting a planted byte, and its message tells the operator to grant
    /// pg_read_binary_file. A grant made in answer should take effect on the next cycle.</item>
    /// <item>A 42501 while the verdict says granted means the grant was revoked, or the login changed, since the
    /// check. Every binary-route read would fail until the hour ran out.</item>
    /// </list>
    /// The cached <see cref="PgCurrentLogFileCapability"/> verdict goes only on a 42501 that names pg_current_logfile
    /// (#12102 review), so a login with pg_monitor and no pg_read_file is not re-probed every run.
    /// A 42501 on the text route leaves the verdict alone, so a target that never granted pg_read_file is not
    /// re-probed every cycle. A 22021 on a database whose encoding the binary route does not serve leaves it
    /// alone too, since no grant changes that answer. A proven write to the STORE leaves it alone (#4051 round-2
    /// review), because that fault says nothing about the target's log. The checks run cheapest first and
    /// allocate nothing for a fault that is not a <see cref="PostgresException"/>, because the general handler
    /// that calls this is also the OutOfMemoryException landing pad.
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
    /// #4251 round-1 review, M1: drops a stale "readable" pg_file_settings verdict when pg_server_config's
    /// file-settings query is refused (42501: the grant was revoked, or the login changed, since the check),
    /// so the next cycle re-probes and falls back to the pg_settings-only query instead of failing until the
    /// hour runs out — without this, every pg_server_config cycle lost the WHOLE pg_settings snapshot for up
    /// to <see cref="PgFileSettingsCapability.CacheTtl"/>, the one outcome <see cref="PgServerConfigCollector"/>
    /// must never have.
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
