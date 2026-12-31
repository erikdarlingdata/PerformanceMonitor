/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Stores RDS log API deadlock reports into <c>collect.pg_deadlocks</c>, the managed-PostgreSQL sibling of <see cref="RdsPlanIngestor"/>.
/// Owns its <see cref="RdsLogSource"/>: the source keeps a consumed resume marker per (instance, file), so sharing one with plan
/// capture would starve whichever runs second. Parsing is <c>PgDeadlockLogParser.Extract</c>, shared with the <c>pg_read_file</c>
/// route. Writes go through <c>PgDeadlocksCollector</c>'s definition.
/// </summary>
public sealed class RdsDeadlockIngestor
{
    private readonly NpgsqlDataSource _postgres;
    private readonly RdsLogSource _logs;
    private readonly ILogger? _logger;

    /// <summary>#4708: where this ingestor's log positions survive a restart, or null for a source that keeps
    /// them in memory only (a test that does not need a store).</summary>
    private readonly RdsResumeStore? _resume;

    /// <summary>The csvlog partial-record carry (#4053 part c2). This ingestor's own book, never shared (see <see cref="RdsLogSource"/>).</summary>
    private readonly RdsCsvlogCarryBook _csvCarry = new();

    /// <summary>
    /// The deadlock report a chunk ended inside, held for the next chunk (#4735 item 4). One book per ingestor, like
    /// the csvlog one, for the same reason.
    /// </summary>
    private readonly RdsDeadlockCarryBook _reportCarry = new();

    /// <summary>Test seam: null writes to the store (<see cref="WriteAsync"/>). A test sets it to count stored reports without a store (#4735).</summary>
    internal Func<IReadOnlyList<PgDeadlocksCollector.Row>, CancellationToken, Task<int>>? RowWriter { get; init; }

    /// <summary>
    /// The tick source for the store time this ingestor reports on <see cref="RdsIngestOutcome.StoreMs"/> (#9523): null
    /// is the process stopwatch. A test sets it so a duration is a stated number. Nothing in the service sets it.
    /// </summary>
    internal Func<long>? StoreClock { get; init; }

    public RdsDeadlockIngestor(NpgsqlDataSource postgres, RdsLogSource? logs = null, ILogger? logger = null, RdsResumeStore? resume = null, RdsEndpointVerifier? verifier = null, AwsRoleCredentialCache? roles = null, RdsLookupCache? lookups = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logs = logs ?? new RdsLogSource(logger: logger, verifier: verifier, roles: roles, lookups: lookups);
        _logger = logger;
        _resume = resume;
    }

    /// <param name="host">A non-RDS host means this transport does not apply (the <c>pg_read_file</c> route is used), and the
    /// outcome says so instead of reporting an empty log (#3017).</param>
    /// <returns>Rows stored and whether the log was reached (<see cref="RdsIngestOutcome.SourceReached"/>, so an unread log is not
    /// claimed empty).</returns>
    /// <exception cref="PgLogTimezoneUnsupportedException">The log is stamped in a non-UTC zone (#2993), so the runner can name the
    /// setting.</exception>
    /// <param name="pgLogUsesCsvlog">#4053: <c>log_destination</c> includes <c>csvlog</c> (the caller probes it). True reads the newest
    /// <c>.csv</c> file through <see cref="RdsCsvlogCarry"/> instead of the stderr file.</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        bool logTimezoneIsUtc = false,
        bool pgLogUsesCsvlog = false,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        PgLogZoneCheck? zoneCheck = null,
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
        var outcome = await _logs.RunPassesAsync(
            nameof(RdsDeadlockIngestor), serverId, host,
            () => IngestPassAsync(serverId, storageName, host, logTimezoneIsUtc, pgLogUsesCsvlog, loginConnectionString, role, zoneCheck, store, cancellationToken));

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
        string? loginConnectionString,
        AwsRoleKey? role,
        PgLogZoneCheck? zoneCheck,
        RdsStorePhase store,
        CancellationToken cancellationToken)
    {
        RdsLogSource.LogChunk? chunk;

        var kind = pgLogUsesCsvlog ? RdsLogSource.LogFileKind.Csv : RdsLogSource.LogFileKind.Stderr;

        try
        {
            chunk = await _logs.ReadNewestAsync(host, kind, serverId, cancellationToken, loginConnectionString, role);
        }
        catch (RdsRunTimeoutException)
        {
            /* Before the role arm: an unanswered role is inside it, and only this type makes the worker try less often (#13272). */
            throw;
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
            /* #4053 part c1's own arm on the log-events ingestor, mirrored here: propagated UNWRAPPED so
               DarlingWorker's PgNoCsvlogFileException arm invalidates PgLogFormatCapability's cached verdict
               for this server, the same fix a stale "csvlog is on" cache needs on this route too. */
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2633's fix, shared: rethrown so the runner degrades an authorization refusal to PERMISSIONS,
               naming which kind of nothing was found, instead of a SUCCESS row claiming the log was opened
               and empty. */
            _logger?.LogWarning(
                "RDS deadlock log unavailable for {Server}: {Message} — deadlock capture is skipped for "
                + "this target this cycle; every other collector is unaffected.",
                storageName, RdsControlPlaneUnavailableException.TextOf(ex));

            throw new RdsLogUnavailableException(
                RdsControlPlaneUnavailableException.TextOf(ex), RdsLogUnavailableException.IsAuthorizationRefusal(ex), ex);
        }

        if (chunk is null)
        {
            /* #3017: NOT_REACHED, not zero rows. ReadNewestAsync answers null for exactly one reason — the
               host is not an RDS or Aurora endpoint, so RdsEndpoint.TryParse declined and no AWS call was
               made. Every other outcome either throws or hands back a chunk. Returning a bare 0 here made
               this indistinguishable from a log that was opened and held nothing, and the runner stamped the
               cycle with a sentence claiming the second. */
            return (RdsIngestOutcome.NotReached, false);
        }

        var (carry, carryKey, droppedByRotation, currentFileName) = pgLogUsesCsvlog
            ? _csvCarry.CarryFor(chunk.Value.Resume.Key, chunk.Value.StartsAtFileStart)
            : (RdsCsvlogCarry.CsvCarry.Empty, null, default(CsvDiscardCounts), null);

        var (heldReport, reportKey, reportFileName, abandonedReport) = pgLogUsesCsvlog
            ? (string.Empty, null, null, string.Empty)
            : _reportCarry.CarryFor(chunk.Value.Resume.Key);

        /* A chunk of a file that is no longer the newest and has nothing more pending is that file's last: a report
           it ends inside can never be finished. */
        var moreCanArrive = !chunk.Value.ReadAgain || chunk.Value.MoreAvailable;

        var (written, foreignZoneLines, portionDiscards, raiseShapedSkipped, nextCarry, nextReport) = await StoreAsync(
            serverId, storageName, chunk.Value.Text, logTimezoneIsUtc, pgLogUsesCsvlog,
            carry, chunk.Value.MoreAvailable, heldReport, abandonedReport, moreCanArrive, zoneCheck, store, cancellationToken);

        /* THE MARKER MOVES HERE AND NOWHERE ELSE. Reaching this line means everything the chunk held is
           either in the store or was nothing to store; anything else threw out of StoreAsync above and
           left the marker where it was, so the next cycle asks RDS for the same window again.

           The order is the fix (#3008). While the marker advanced inside ReadNewestAsync, a parse fault, a
           COPY that tripped its deadline, a dropped store connection or a cancelled cycle each consumed a
           window nobody stored — and DownloadDBLogFilePortion does not hand the same bytes out twice, so
           every deadlock in it was gone with no error naming the loss. The csvlog carry moves alongside it
           for the same reason (#4053 part c2, mirroring RdsLogEventIngestor's own commit). */
        _logs.CommitResume(chunk.Value.Resume);

        var resumeAdvanced = !string.IsNullOrEmpty(chunk.Value.Resume.Marker);

        var csvDiscards = default(CsvDiscardCounts);

        /* A chunk that moved the position to the next file is never read again, so its csvlog carry commits with it (#12520).
           The portion's discards and the rotation drop count only with that commit (#12603). */
        if (carryKey is not null && (resumeAdvanced || !string.IsNullOrEmpty(chunk.Value.Resume.NextKey)))
        {
            csvDiscards = portionDiscards.Plus(_csvCarry.Commit(carryKey, currentFileName, nextCarry, droppedByRotation));
        }

        /* The held report moves with the position for the same reason, and only when it moved: on a replay the same
           chunk comes back, and holding its tail twice would glue it onto itself. */
        if (reportKey is not null && (resumeAdvanced || !string.IsNullOrEmpty(chunk.Value.Resume.NextKey)))
        {
            _reportCarry.Commit(reportKey, reportFileName, nextReport);
        }

        /* #4708: the position is saved AFTER the chunk's rows are stored and the in-process position has moved, never
           before, so a crash between the two re-reads a window (rows dedupe on their identity hash) rather than
           resuming past one.

           NOT while a report is held (#4735). The held head lives in memory only, so a position saved past this chunk
           would start a restarted process in the middle of the report: no header left for Extract to find, and the
           deadlock never stored. The saved position stays where the last finished chunk left it, and a restart reads
           this chunk again; the rows before the report dedupe on their identity hash, as for any replay. The csvlog
           carry's held record is left as it was (RdsLogEventIngestor): its holds happen on most chunks, a held report
           is rare. */
        if (_resume is not null && nextReport.Length == 0)
        {
            await store.TimeAsync(() => _resume.SaveAsync(serverId, kind, chunk.Value.Resume, cancellationToken));
        }

        return (RdsIngestOutcome.Read(written, foreignZoneLines, csvDiscards.Total, raiseShapedSkipped: raiseShapedSkipped,
            filesSkipped: chunk.Value.FilesSkipped, resumeFileMissing: chunk.Value.ResumeFileMissing, csvDiscards: csvDiscards), chunk.Value.ReadAgain);
    }

    /// <summary>
    /// Parse a chunk and store what it held, or throw. The resume marker has one commit point above this: an
    /// empty chunk or one with no deadlocks is a legitimate zero, and every failure leaves via an exception.
    /// </summary>
    private async Task<(int Written, int ForeignZoneLines, CsvDiscardCounts CsvDiscards, int RaiseShapedSkipped, RdsCsvlogCarry.CsvCarry NextCarry, string NextReport)> StoreAsync(
        int serverId,
        string storageName,
        string text,
        bool logTimezoneIsUtc,
        bool pgLogUsesCsvlog,
        RdsCsvlogCarry.CsvCarry carry,
        bool additionalDataPending,
        string heldReport,
        string abandonedReport,
        bool moreCanArrive,
        PgLogZoneCheck? zoneCheck,
        RdsStorePhase store,
        CancellationToken cancellationToken)
    {
        List<PgDeadlockLogParser.ParsedDeadlock> deadlocks;
        int foreignZoneLines;
        var csvDiscards = default(CsvDiscardCounts);
        var raiseShapedSkipped = 0;
        var nextCarry = RdsCsvlogCarry.CsvCarry.Empty;
        var nextReport = string.Empty;

        if (pgLogUsesCsvlog)
        {
            if (string.IsNullOrEmpty(text) && string.IsNullOrEmpty(carry.Partial))
            {
                return (0, 0, default, 0, carry, nextReport);
            }

            var portion = RdsCsvlogCarry.ParseCsvPortion(carry, text, additionalDataPending);
            var entries = portion.Entries;
            csvDiscards = portion.Discards;
            nextCarry = portion.Next;

            /* The SAME foreign-zone rule the stderr path applies below — PgLogEventsCollector's own,
               shared here rather than the private copy PgDeadlocksCollector's SQL route used to keep
               (#4053 part c2 dedupe). */
            /* #6866: a named local log_timezone is proved against the target first, one statement for the portion. */
            var (kept, keptForeignZoneLines) = await PgLogNamedZone.FilterEntriesAsync(
                entries, logTimezoneIsUtc, zoneCheck?.Setting, zoneCheck?.Resolver, cancellationToken);
            foreignZoneLines = keptForeignZoneLines;

            deadlocks = new List<PgDeadlockLogParser.ParsedDeadlock>();
            foreach (var entry in kept)
            {
                /* #4058 item 1: the same restricted RAISE-shaped check PgDeadlocksCollector's own csvlog
                   branch applies — checked only for an entry that already matches the deadlock candidate
                   shape FromEntry itself tests, and counted rather than falling through FromEntry's silent
                   null for "not a deadlock at all". */
                if (entry.Severity == "ERROR"
                    && entry.Message.TrimEnd() == "deadlock detected"
                    && !string.IsNullOrWhiteSpace(entry.Detail)
                    && PgDeadlockLogParser.IsRaiseShaped(entry))
                {
                    raiseShapedSkipped++;
                    continue;
                }

                var parsed = PgDeadlockLogParser.FromEntry(entry);

                if (parsed is not null)
                {
                    deadlocks.Add(parsed.Value);
                }
            }
        }
        else
        {
            if (string.IsNullOrEmpty(text) && heldReport.Length == 0 && abandonedReport.Length == 0)
            {
                /* Nothing new and nothing held: nothing to store. A held report goes through Step even when the chunk
                   is empty, because the last chunk of a rotated file is often empty and that is the report's last
                   chance to be stored (#4735). */
                return (0, 0, default, 0, nextCarry, nextReport);
            }

            /* Not inside IngestAsync's tolerant catch, which covers the AWS FETCH. A parse refusal is a
               statement about the target's configuration rather than about reaching it, and it has to reach the
               runner to be classified.

               It also has to leave WITHOUT the marker being committed, which is why this whole method sits
               ahead of the commit rather than around it: a refused zone that consumed the window would discard
               every report in it, and the setting that caused the refusal is fixable, so those reports are
               worth still being there afterwards (#3008). */
            var portion = RdsDeadlockCarry.Step(heldReport, text, moreCanArrive);
            nextReport = portion.Next;

            if (portion.StoredUnfinished)
            {
                _logger?.LogDebug(
                    "RDS deadlock log for {Server}: a report is still unfinished after one more chunk, or nothing more can "
                    + "arrive for it; storing it as it is (#4735)",
                    storageName);
            }

            /* #6866: the held report is checked in the same statement as the chunk's text. */
            var zones = await PgLogNamedZone.ResolveBodyAsync(
                portion.Text + "\n" + abandonedReport, logTimezoneIsUtc, zoneCheck?.Setting, zoneCheck?.Resolver, cancellationToken);

            deadlocks = PgDeadlockLogParser.Extract(portion.Text, logTimezoneIsUtc, zones, out foreignZoneLines);

            if (abandonedReport.Length > 0)
            {
                /* A report held for a file this read did not come from, whose own last chunk never came (RDS stopped
                   listing it): nothing can finish it, so it is stored as it is and ahead of this chunk's reports, being
                   older, instead of being dropped when the carry moves to the new file (#4735). */
                _logger?.LogDebug(
                    "RDS deadlock log for {Server}: a report held for a log file that was not read to its end can never "
                    + "be finished; storing it as it is (#4735)",
                    storageName);

                deadlocks.InsertRange(0, PgDeadlockLogParser.Extract(abandonedReport, logTimezoneIsUtc, zones, out var abandonedForeignZoneLines));
                foreignZoneLines += abandonedForeignZoneLines;
            }
        }

        if (deadlocks.Count == 0)
        {
            /* A log slab with no deadlocks in it is the ordinary case. Not worth a log line every cycle. */
            return (0, foreignZoneLines, csvDiscards, raiseShapedSkipped, nextCarry, nextReport);
        }

        var rows = new List<PgDeadlocksCollector.Row>(deadlocks.Count);

        foreach (var deadlock in deadlocks)
        {
            rows.Add(new PgDeadlocksCollector.Row(
                OccurredAtUtc: deadlock.OccurredAtUtc,
                VictimPid: deadlock.VictimPid,
                ParticipantCount: deadlock.ParticipantCount,
                DeadlockHash: deadlock.DeadlockHash,
                LockModes: deadlock.LockModes,
                Resources: deadlock.Resources,
                VictimStatement: deadlock.VictimStatement,
                GraphText: deadlock.GraphText));
        }

        return (
            await store.TimeAsync(() => RowWriter is { } writeRows
                ? writeRows(rows, cancellationToken)
                : WriteAsync(serverId, storageName, rows, cancellationToken)),
            foreignZoneLines, csvDiscards, raiseShapedSkipped, nextCarry, nextReport);
    }

    /// <summary>
    /// The same binary COPY the collector runner uses, driven by the collector's own definition, through the
    /// write the RDS ingestors share (<see cref="RdsCopyWriter"/>).
    /// </summary>
    private Task<int> WriteAsync(
        int serverId,
        string storageName,
        IReadOnlyList<PgDeadlocksCollector.Row> rows,
        CancellationToken cancellationToken)
    {
        return RdsCopyWriter.WriteAsync(
            PgDeadlocksCollector.Instance,
            _postgres,
            _logger,
            serverId,
            storageName,
            rows,
            "deadlock report(s)",
            "the RDS log API",
            cancellationToken);
    }
}
