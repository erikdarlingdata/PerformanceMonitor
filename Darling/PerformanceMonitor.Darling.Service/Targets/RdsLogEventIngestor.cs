/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Stores classified log events fetched from the RDS log API into <c>collect.pg_log_events</c> (#3601) —
/// the managed-PostgreSQL half of the log-event pipeline, and <see cref="RdsDeadlockIngestor"/>'s sibling
/// in every structural respect.
///
/// <para><b>Its own <see cref="RdsLogSource"/>, not a shared one</b>, for the deadlock ingestor's reason:
/// the source keeps an in-memory resume marker per (instance, file), consumed on every read, so sharing
/// one with the plan or deadlock ingestor would starve whichever ran second. Three ingestors, three
/// markers, one API. Unifying them onto one read of the chunk and one classifier pass — which is what the
/// pipeline makes possible for the first time — is the follow-up the classifier's header names; tonight
/// the two existing ingestors are untouched and this one arrives beside them.</para>
///
/// <para><b>What it deliberately does NOT duplicate.</b> Assembly, classification, redaction and hashing
/// are <see cref="PgLogEventClassifier"/>'s, the same parsers the <c>pg_read_file</c> route's
/// <see cref="PgLogEventsCollector"/> runs, keyed with the same store key (#4004); this type hands it the chunk's
/// text and gets rows. The WRITE
/// goes through <c>PgCollectorRowWriter</c> and the collector's own definition, so column order and the
/// COPY command are the collector's. The marker moves after the write and nowhere else (#3008).</para>
/// </summary>
public sealed class RdsLogEventIngestor
{
    /// <summary>
    /// The <c>log_line_prefix</c> every RDS and Aurora PostgreSQL instance runs under: the engine's default
    /// parameter group sets it, and unlike almost every other setting the RDS/Aurora documentation lists it
    /// as NOT modifiable — there is no parameter to change it to anything else (#4501 round 2). That is what
    /// makes passing it here safe: <see cref="PgLogEntryAssembler.ForgeryCheckFor"/> already reads its
    /// client fields as sitting BEFORE the pid, not after, so it returns "no check" for this exact string —
    /// the correct answer, since there is no forgery surface to guard on this transport.
    /// </summary>
    internal const string DefaultLogLinePrefix = "%t:%r:%u@%d:[%p]:";

    private readonly NpgsqlDataSource _postgres;
    private readonly PgLogEventClassifier _classifier;
    private readonly RdsLogSource _logs;
    private readonly ILogger? _logger;

    /// <summary>#4708: where this ingestor's log positions survive a restart, or null for a source that keeps
    /// them in memory only (a test that does not need a store).</summary>
    private readonly RdsResumeStore? _resume;

    /// <summary>
    /// The csvlog partial-record carry (#4053 part c1), extracted (#4053 part c2) into
    /// <see cref="RdsCsvlogCarryBook"/> at its original behaviour — this ingestor's own book, never shared
    /// with another, for the reason <see cref="RdsLogSource"/>'s own marker remark gives.
    /// </summary>
    private readonly RdsCsvlogCarryBook _csvCarry = new();

    /// <summary>
    /// The last stderr entry of a portion that RDS said had more pending, held for the next portion (#7186). The portion
    /// call is consume-once, so an entry cut between its primary line and its DETAIL or STATEMENT line was stored without
    /// them and the orphaned lines in the next portion were dropped. One book per ingestor, like the csvlog one.
    /// </summary>
    private readonly RdsDeadlockCarryBook _entryCarry = new();

    /// <summary>
    /// Where the parsed events go: null is the real COPY into the store (<see cref="WriteAsync"/>). A test that has no
    /// store sets it, so the events that are stored can be read back without one (#7186). Nothing in the service sets it.
    /// </summary>
    internal Func<IReadOnlyList<PgLogEvent>, CancellationToken, Task<int>>? RowWriter { get; init; }

    /// <summary>
    /// The tick source for the store time this ingestor reports on <see cref="RdsIngestOutcome.StoreMs"/> (#9523): null
    /// is the process stopwatch. A test sets it so a duration is a stated number. Nothing in the service sets it.
    /// </summary>
    internal Func<long>? StoreClock { get; init; }

    /// <param name="logHashKey">The store's log-hash key (#4004), the same instance the <c>pg_read_file</c> route's
    /// runs carry, so the two transports store identical identities for identical text.</param>
    public RdsLogEventIngestor(NpgsqlDataSource postgres, PgLogHashKey logHashKey, RdsLogSource? logs = null, ILogger? logger = null, RdsResumeStore? resume = null, RdsEndpointVerifier? verifier = null, AwsRoleCredentialCache? roles = null, RdsLookupCache? lookups = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _classifier = new PgLogEventClassifier(logHashKey ?? throw new ArgumentNullException(nameof(logHashKey)));
        _logs = logs ?? new RdsLogSource(logger: logger, verifier: verifier, roles: roles, lookups: lookups);
        _logger = logger;
        _resume = resume;
    }

    /// <param name="host">The target's connection host. A non-RDS host means this transport does not apply
    /// — it uses the <c>pg_read_file</c> route — and the outcome says so rather than reporting an empty log
    /// (#3017).</param>
    /// <exception cref="PgLogTimezoneUnsupportedException">The log is stamped in a non-UTC zone (#2993).
    /// Propagated so the runner names the setting; the marker is not committed, so the window comes back
    /// once the setting is fixed.</exception>
    /// <param name="pgLogUsesCsvlog">#4053 part c1: whether the target's <c>log_destination</c> includes
    /// <c>csvlog</c>, read by the caller through <see cref="PgLogFormatCapability"/> on its own connection —
    /// this ingestor reaches the log through the AWS API, not SQL, so it has no connection of its own to probe
    /// with. True reads the newest <c>.csv</c> file through <see cref="PgServerLogCsvParser"/> instead of the
    /// stderr file; false is today's stderr route, unchanged.</param>
    /// <param name="logErrorVerbosity">#12075: the target's server-wide <c>log_error_verbosity</c>, read by the caller through
    /// <see cref="PgLogFormatCapability.ErrorVerbosityAsync"/> beside <paramref name="pgLogUsesCsvlog"/>. The stderr route
    /// reads a message's SQLSTATE front by it. Unknown (the default) keeps the reader's own rule.</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        bool logTimezoneIsUtc = false,
        bool pgLogUsesCsvlog = false,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        PgLogZoneCheck? zoneCheck = null,
        PgLogErrorVerbosity logErrorVerbosity = PgLogErrorVerbosity.Unknown,
        CancellationToken cancellationToken = default)
    {
        /* #4708: what the last process saved for this server is loaded once, before its first read, so a
           restart resumes from the saved file and marker instead of the newest file's last lines. */
        var store = new RdsStorePhase(StoreClock);

        if (_resume is not null)
        {
            await store.TimeAsync(() => _resume.RestoreAsync(_logs, serverId, cancellationToken));
        }

        /* #4708: a rotated file is finished and the newest file opened in the SAME cycle (bounded), rather than
           the old file on one cycle and the new one on the next. */
        /* #12120: the slow-statement allowance is the cycle's, not each pass's. Every pass spends from this one balance, so the
           cycle's passes together store at most PgSlowStatementCap.MaxRowsPerCycle, as the self-hosted route's single read does. */
        var slowAllowance = new StrongBox<int>(PgSlowStatementCap.MaxRowsPerCycle);

        var outcome = await RdsLogSource.RunPassesAsync(
            () => IngestPassAsync(serverId, storageName, host, logTimezoneIsUtc, pgLogUsesCsvlog, logErrorVerbosity, loginConnectionString, role, zoneCheck, store, slowAllowance, cancellationToken));

        /* #9523: the store time of the whole cycle (the restore above, each pass's COPY and position save) goes out
           with the outcome, so the runner books it as storage time and the AWS calls and the parse as the fetch. */
        return outcome with { StoreMs = store.ElapsedMs };
    }

    /// <summary>
    /// One read of the log: fetch a chunk, store its rows, then commit the position and save it. The
    /// second value is <see cref="RdsLogSource.LogChunk.ReadAgain"/>: the chunk came from a file that is no
    /// longer the newest, so the caller reads again.
    /// </summary>
    private async Task<(RdsIngestOutcome Outcome, bool ReadAgain)> IngestPassAsync(
        int serverId,
        string storageName,
        string host,
        bool logTimezoneIsUtc,
        bool pgLogUsesCsvlog,
        PgLogErrorVerbosity logErrorVerbosity,
        string? loginConnectionString,
        AwsRoleKey? role,
        PgLogZoneCheck? zoneCheck,
        RdsStorePhase store,
        StrongBox<int> slowAllowance,
        CancellationToken cancellationToken)
    {
        RdsLogSource.LogChunk? chunk;

        var kind = pgLogUsesCsvlog ? RdsLogSource.LogFileKind.Csv : RdsLogSource.LogFileKind.Stderr;

        try
        {
            chunk = await _logs.ReadNewestAsync(host, kind, serverId, cancellationToken, loginConnectionString, role);
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* #5452: the server's AWS role could not be used. Propagated as the role exception itself, not wrapped in the
               unavailable type: DarlingWorker's role arm records its message (PERMISSIONS for a configuration refusal,
               ERROR for the rest), and the wrapper's text scan for an authorization refusal must not reclassify it. */
            throw assume;
        }
        catch (RdsEndpointMismatchException)
        {
            /* The host is not the endpoint AWS reports for this id: propagated UNWRAPPED so DarlingWorker records
               the PERMISSIONS outcome with this message, not the IAM text the wrapped type carries. */
            throw;
        }
        catch (PgNoCsvlogFileException)
        {
            /* #4053 review round 1 (item 4): the stale-csv check inside NewestLogFileAsync throws this
               directly — propagated UNWRAPPED, not folded into RdsLogUnavailableException below, so it
               reaches DarlingWorker's own PgNoCsvlogFileException arm, the same arm the self-hosted
               pg_read_file route's "no .csv file yet" fault reaches. That arm invalidates
               PgLogFormatCapability's cached verdict for this server, which is exactly the fix a stale
               "csvlog is on" cache needs: csvlog was turned off, the cache hasn't caught up, and the next
               probe re-reads log_destination instead of this route reading a dead .csv listing forever. */
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2633's fix, shared: rethrown so the runner degrades an authorization refusal to PERMISSIONS
               rather than recording a SUCCESS row that claims the log was opened and held nothing. */
            _logger?.LogWarning(
                "RDS log unavailable for {Server}: {Message} — log-event capture is skipped for this target "
                + "this cycle; every other collector is unaffected.",
                storageName, ex.Message);

            throw new RdsLogUnavailableException(
                ex.Message, RdsLogUnavailableException.IsAuthorizationRefusal(ex), ex);
        }

        if (chunk is null)
        {
            /* #3017: NOT_REACHED, not zero rows — the host is not an RDS or Aurora endpoint, no AWS call was
               made, and nothing is known about the log. */
            return (RdsIngestOutcome.NotReached, false);
        }

        var (carry, carryKey, droppedByRotation, currentFileName) = pgLogUsesCsvlog
            ? _csvCarry.CarryFor(chunk.Value.Resume.Key, chunk.Value.StartsAtFileStart)
            : (RdsCsvlogCarry.CsvCarry.Empty, null, 0, null);

        var (heldEntry, entryKey, entryFileName, abandonedEntry) = pgLogUsesCsvlog
            ? (string.Empty, null, null, string.Empty)
            : _entryCarry.CarryFor(chunk.Value.Resume.Key);

        if (abandonedEntry.Length > 0)
        {
            /* An entry held for a log file that was not read to its end, whose own last portion never came (RDS stopped
               listing it): nothing can finish it, and Commit replaces it when the carry moves to this file. Unlike a plan
               fragment it starts with a complete primary line, so it is stored as it is, as RdsDeadlockIngestor stores
               its abandoned report: StoreAsync puts it ahead of this portion's text. The line records it (#7186). */
            _logger?.LogDebug(
                "RDS log for {Server}: a log entry held for a log file that was not read to its end can never be "
                + "finished; storing it as it is as the read moves on to {File} (#7186)",
                storageName, entryFileName);
        }

        var (written, foreignZoneLines, csvRecordsDiscarded, nextCarry, nextEntry, errorVerbosityReread, slowDropped) = await StoreAsync(
            serverId, storageName, chunk.Value.Text, logTimezoneIsUtc, pgLogUsesCsvlog, logErrorVerbosity,
            carry, chunk.Value.MoreAvailable, heldEntry, abandonedEntry, zoneCheck, MonitoringLoginOf(loginConnectionString), store, slowAllowance, cancellationToken);

        /* THE MARKER MOVES HERE AND NOWHERE ELSE (#3008), and the csvlog carry moves alongside it for the
           same reason: DownloadDBLogFilePortion is consume-once, so a store failure must leave both the
           marker AND the partial record exactly where they were, not just the marker. A process restart
           between here and the next read loses at most the one record this carry holds. */
        _logs.CommitResume(chunk.Value.Resume);

        /* #4053 review round 1 (item 3): the carry advances ONLY when the marker actually did —
           CommitResume is a no-op on an empty/null marker (a replay), and gluing this portion's carry onto
           itself in that case would apply the same bytes' tail twice. */
        var resumeAdvanced = !string.IsNullOrEmpty(chunk.Value.Resume.Marker);

        if (carryKey is not null && resumeAdvanced)
        {
            csvRecordsDiscarded += _csvCarry.Commit(carryKey, currentFileName, nextCarry, droppedByRotation);
        }

        /* The held stderr entry moves with the marker and only when it advanced, as the csvlog carry does. The position is
           saved past it all the same (below): a restart between here and the next read loses the one entry held. */
        if (entryKey is not null && resumeAdvanced)
        {
            _entryCarry.Commit(entryKey, entryFileName, nextEntry);
        }

        /* #4708: the position is saved AFTER the chunk's rows are stored and the in-process position has moved, never
           before, so a crash between the two re-reads a window (rows dedupe on their identity hash) rather than
           resuming past one. */
        if (_resume is not null)
        {
            await store.TimeAsync(() => _resume.SaveAsync(serverId, kind, chunk.Value.Resume, cancellationToken));
        }

        return (RdsIngestOutcome.Read(written, foreignZoneLines, csvRecordsDiscarded,
            filesSkipped: chunk.Value.FilesSkipped, resumeFileMissing: chunk.Value.ResumeFileMissing,
            errorVerbosityReread: errorVerbosityReread, slowStatementsDropped: slowDropped), chunk.Value.ReadAgain);
    }

    /// <summary>
    /// The login the service monitors the target as, read from the connection string the run was given (#12086), so the wait sampler's
    /// own sleep statements that login ran are left out of the slow-statement family. Null when no connection string came with the call.
    /// </summary>
    internal static string? MonitoringLoginOf(string? connectionString)
        => string.IsNullOrEmpty(connectionString) ? null : new NpgsqlConnectionStringBuilder(connectionString).Username;

    private async Task<(int Written, int ForeignZoneLines, int CsvRecordsDiscarded, RdsCsvlogCarry.CsvCarry NextCarry, string NextEntry, bool ErrorVerbosityReread, int SlowDropped)> StoreAsync(
        int serverId,
        string storageName,
        string text,
        bool logTimezoneIsUtc,
        bool pgLogUsesCsvlog,
        PgLogErrorVerbosity logErrorVerbosity,
        RdsCsvlogCarry.CsvCarry carry,
        bool additionalDataPending,
        string heldEntry,
        string abandonedEntry,
        PgLogZoneCheck? zoneCheck,
        string? monitoringLogin,
        RdsStorePhase store,
        StrongBox<int> slowAllowance,
        CancellationToken cancellationToken)
    {
        List<PgLogEvent> events;
        int foreignZoneLines;
        var csvRecordsDiscarded = 0;
        var nextCarry = RdsCsvlogCarry.CsvCarry.Empty;
        var nextEntry = string.Empty;
        var errorVerbosityReread = false;

        if (pgLogUsesCsvlog)
        {
            if (string.IsNullOrEmpty(text) && string.IsNullOrEmpty(carry.Partial))
            {
                return (0, 0, 0, carry, nextEntry, false, 0);
            }

            var portion = RdsCsvlogCarry.ParseCsvPortion(carry, text, additionalDataPending);
            var entries = portion.Entries;
            csvRecordsDiscarded = portion.RecordsDiscarded;
            nextCarry = portion.Next;

            /* The SAME foreign-zone rule the stderr path applies below, via PgLogEventClassifier's own
               assembler-backed overload — restated here because the csv parser accepts every zone and leaves
               the decision to this filter (its own #4053 fix), the same trade PgLogEventsCollector.ReadAsync's
               csvlog arm makes on the self-hosted route. */
            /* #6866: a named local log_timezone is proved against the target first, one statement for the portion. */
            var (kept, keptForeignZoneLines) = await PgLogNamedZone.FilterEntriesAsync(
                entries, logTimezoneIsUtc, zoneCheck?.Setting, zoneCheck?.Resolver, cancellationToken);
            foreignZoneLines = keptForeignZoneLines;
            events = _classifier.Classify(kept, monitoringLogin);
        }
        else
        {
            if (string.IsNullOrEmpty(text) && heldEntry.Length == 0 && abandonedEntry.Length == 0)
            {
                return (0, 0, 0, nextCarry, nextEntry, false, 0);
            }

            /* #7186: the last entry of a portion RDS said had more pending may be cut before its DETAIL or STATEMENT
               line, so it is held for the next portion instead of being stored without them. Only then: a portion
               with nothing more pending ends the log as it stands, and its last entry is whole. The held entry goes
               through Step even when this portion is empty, so a file's last portion stores what is held. */
            var portion = RdsDeadlockCarry.Step(heldEntry, text, additionalDataPending, PgLogEntryAssembler.UnfinishedTailStart);
            nextEntry = portion.Next;
            text = portion.Text;

            /* An entry abandoned with its file is stored as it is, ahead of this portion (a different file's text). */
            if (abandonedEntry.Length > 0)
            {
                text = (abandonedEntry.EndsWith('\n') ? abandonedEntry : abandonedEntry + "\n") + text;
            }

            if (text.Length == 0)
            {
                return (0, 0, 0, nextCarry, nextEntry, false, 0);
            }

            /* Outside IngestAsync's tolerant catch, which covers the AWS FETCH: a zone refusal is a statement
               about the target's configuration and has to reach the runner uncommitted (#3008). #4046 part 1b:
               logTimezoneIsUtc skips and counts a foreign-zone line instead of throwing, the same trade the
               self-hosted route already makes. #4501 round 2: this transport's prefix is not "not yet
               collected" the way a self-hosted target's can be — RDS and Aurora fix log_line_prefix at
               DefaultLogLinePrefix, unwritable by any parameter group setting, so passing it (rather than
               falling back to no separator check) keeps a K1-shaped statement line
               (`statement: SELECT 'ERROR:  x'`) that the no-separator fallback would otherwise refuse. */
            var zones = await PgLogNamedZone.ResolveBodyAsync(
                text, logTimezoneIsUtc, zoneCheck?.Setting, zoneCheck?.Resolver, cancellationToken);

            /* #12078: a read whose entries are in the other format than logErrorVerbosity names is reported, so the
               runner asks the target for the setting again; the setting still decides how these entries are read. */
            var entries = PgLogEntryAssembler.Assemble(text, logTimezoneIsUtc, DefaultLogLinePrefix, zones, logErrorVerbosity, out foreignZoneLines);
            errorVerbosityReread = PgLogEntryAssembler.SawTheOtherFormat(entries, logErrorVerbosity);
            events = _classifier.Classify(entries, monitoringLogin);
        }

        /* #12049: the slowest slow-statement rows of this read, up to the cycle's remaining allowance, are stored; the count left out reaches
           the run's collection-log row under PgLogEventsCollector.SlowStatementsDroppedMeasurement, as on the self-hosted route. */
        var slowDropped = PgSlowStatementCap.Apply(events, slowAllowance.Value);

        /* #12120: what this pass keeps comes off the cycle's balance, so a later pass of the same cycle starts with the rest (and
           with none once the cap is spent, when every slow row it reads is counted as left out). */
        slowAllowance.Value -= events.Count(e => string.Equals(e.Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal));

        if (events.Count == 0)
        {
            return (0, foreignZoneLines, csvRecordsDiscarded, nextCarry, nextEntry, errorVerbosityReread, slowDropped);
        }

        return (await store.TimeAsync(() => WriteAsync(serverId, storageName, events, cancellationToken)), foreignZoneLines, csvRecordsDiscarded, nextCarry, nextEntry, errorVerbosityReread, slowDropped);
    }

    /// <summary>
    /// The same binary COPY the collector runner uses, driven by the collector's own definition, through the
    /// write the RDS ingestors share (<see cref="RdsCopyWriter"/>).
    /// </summary>
    private Task<int> WriteAsync(
        int serverId,
        string storageName,
        IReadOnlyList<PgLogEvent> rows,
        CancellationToken cancellationToken)
    {
        if (RowWriter is { } writeRows)
        {
            return writeRows(rows, cancellationToken);
        }

        return RdsCopyWriter.WriteAsync(
            PgLogEventsCollector.Instance,
            _postgres,
            _logger,
            serverId,
            storageName,
            rows,
            "log event(s)",
            "the RDS log API",
            cancellationToken);
    }
}
