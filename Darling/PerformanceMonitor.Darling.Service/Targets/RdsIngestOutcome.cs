/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// What one AWS-API ingest cycle actually did: how many rows it stored, and whether it reached the source at
/// all (#3017).
///
/// <para><b>The two are one value without this type, and that is the defect.</b> The three ingestors
/// (<see cref="RdsPlanIngestor"/>, <see cref="RdsDeadlockIngestor"/>, <see cref="RdsCpuIngestor"/>) returned a
/// bare <c>int</c>, and <c>DarlingCollectorRunner</c> stamped a zero with a positive claim about the source's
/// contents — "no new deadlocks in the RDS log window", "no new Performance Insights CPU samples this cycle".
/// A zero, though, spans two states the runner could not tell apart: the AWS API answered and the log
/// genuinely held nothing new, or <see cref="RdsEndpoint.TryParse"/> returned null for the host, NO AWS CALL
/// WAS MADE AT ALL, and the ingestor returned 0. The second one renders a sentence about the contents of a log
/// nobody opened.</para>
///
/// <para><b>Why this rather than a second out-parameter or a sentinel row count.</b> A caller cannot take the
/// count and drop the signal: <see cref="Rows"/> is only reachable through a value that also carries
/// <see cref="SourceReached"/>. A negative-row sentinel would have been the same collapse with extra steps —
/// every arithmetic consumer of the count would have to know the convention, and one that did not would file
/// a phantom -1 into <c>collection_log</c>.</para>
///
/// <para><b>This is not the #2633 case and does not overlap it.</b> #2633 stopped a DENIAL arriving as a
/// zero-row success, by rethrowing: a refusal now reaches the runner as an exception and is classified
/// PERMISSIONS. What is left is the one door that is not a failure at all — a target this transport simply
/// does not apply to, answering honestly and quietly. #2633's own closing sentence is the rule both halves
/// serve: a cycle that could not look must not claim it looked.</para>
/// </summary>
/// <param name="Rows">Rows stored. Always 0 when <paramref name="SourceReached"/> is false.</param>
/// <param name="SourceReached">True when this cycle actually asked AWS for the source — so a
/// <paramref name="Rows"/> of 0 is a real statement about what the source held. False when the target's host
/// is not an RDS or Aurora endpoint, so no AWS call was made and nothing at all is known about the
/// source.</param>
/// <param name="ForeignZoneLines">#4046 part 1b: lines this cycle skipped as stamped in a zone other than the
/// target's own UTC <c>log_timezone</c>, the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ForeignZoneLinesMeasurement"/>. Always 0 for a
/// transport that does not carry a zone-stamped prefix (<c>RdsPlanIngestor</c>, <c>RdsCpuIngestor</c>) and
/// for a cycle where the target's setting could not be read, which keeps today's refusal instead.</param>
/// <param name="CsvRecordsDiscarded">#4053 part c1: records the csv parser discarded as a resync fragment or a
/// bad shape, the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.CsvRecordsDiscardedMeasurement"/>. Always 0 for
/// every transport but the csvlog-aware ingestors, and for a cycle that read the stderr file instead.</param>
/// <param name="ForgedCaptures">#4053 part c3: captures the plan ingestor's csvlog route skipped as a query id or
/// duration that did not match the guarded shape a real <c>auto_explain</c> capture always has, the
/// managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgPlanCaptureCollector.ForgedCaptureMeasurement"/>. Always 0 for every
/// transport but the csvlog-aware plan ingestor.</param>
/// <param name="RaiseShapedSkipped">#4058 item 1: deadlock-shaped entries the deadlock ingestor's csvlog route
/// skipped because <see cref="PerformanceMonitor.Collectors.PgDeadlockLogParser.IsRaiseShaped"/> found they were
/// not written by PostgreSQL's own <c>DeadLockReport</c>, the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement"/>. Always 0
/// for every transport but the csvlog-aware deadlock ingestor. LAST member, added rather than inserted, for the
/// same source-compatibility reason <see cref="PerformanceMonitor.Collectors.PgLogEntry.Location"/> gives.</param>
/// <param name="FilesSkipped">#4708: log files that rotated between the file the previous read stopped in and the
/// newest, and that no read opened, the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgServerLogTail.FilesSkippedByRotationMeasurement"/>. Summed over the
/// cycle's read passes; always 0 for a cycle whose position was already on the newest file.</param>
/// <param name="ResumeFileMissing">#4708: true when the cycle held a position (in memory or saved) whose file RDS no
/// longer lists, so it fell back to the newest file's last 10,000 lines, the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ResumeFileMissingMeasurement"/>.</param>
/// <param name="StoreMs">#9523: milliseconds the cycle spent in the monitoring store (the saved-position restore, the
/// watermark read, the COPY and the position save), timed by <see cref="RdsStorePhase"/>. The runner books this as
/// <c>storage_duration_ms</c> and the rest of the run, which is the AWS calls and the parse, as
/// <c>sql_duration_ms</c>.</param>
/// <param name="ErrorVerbosityReread">#12078: true when a stderr read's entries were in the other format than the
/// <c>log_error_verbosity</c> the read was given names (<see cref="PerformanceMonitor.Collectors.PgLogEntryAssembler.SawTheOtherFormat"/>),
/// so the runner asks the target for the setting again on its next cycle, at most once in the cache's lifetime. Always false
/// for every transport but the stderr route of <see cref="RdsLogEventIngestor"/>.</param>
/// <param name="SlowStatementsDropped">#12049: slow-statement rows the log-event ingestor read and left out under
/// <see cref="PerformanceMonitor.Collectors.PgSlowStatementCap"/> (the cap is the cycle's: the passes of one cycle share it, #12120), the managed-route twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.SlowStatementsDroppedMeasurement"/>. Always 0 for every other ingestor.
/// The last member, so callers that pass the earlier members by position are unaffected.</param>
public readonly record struct RdsIngestOutcome(
    int Rows, bool SourceReached, int ForeignZoneLines = 0, int CsvRecordsDiscarded = 0, int ForgedCaptures = 0,
    int RaiseShapedSkipped = 0, int FilesSkipped = 0, bool ResumeFileMissing = false, long StoreMs = 0,
    bool ErrorVerbosityReread = false, int SlowStatementsDropped = 0)
{
    /// <summary>
    /// The source was never asked — this target's host is not an RDS or Aurora endpoint, so this transport
    /// does not apply to it. Zero rows, and zero rows carrying no claim about the source.
    /// </summary>
    public static RdsIngestOutcome NotReached => new(0, false);

    /// <summary>
    /// The source was read and held <paramref name="rows"/> rows worth storing — including zero, which here
    /// is a genuine all-clear bounded by the read's own window rather than an absence of information.
    /// </summary>
    public static RdsIngestOutcome Read(
        int rows, int foreignZoneLines = 0, int csvRecordsDiscarded = 0, int forgedCaptures = 0,
        int raiseShapedSkipped = 0, int filesSkipped = 0, bool resumeFileMissing = false, bool errorVerbosityReread = false,
        int slowStatementsDropped = 0)
        => new(rows, true, foreignZoneLines, csvRecordsDiscarded, forgedCaptures, raiseShapedSkipped,
            filesSkipped, resumeFileMissing, ErrorVerbosityReread: errorVerbosityReread,
            SlowStatementsDropped: slowStatementsDropped);

    /// <summary>
    /// This cycle's outcome after another read pass (#4708): a cycle that finishes a rotated file and then reads
    /// the newest one is two passes, and its row reports both. Counts add; the source was reached if either
    /// pass reached it; a missing resume file on any pass stays reported, and so does a read of entries in the other
    /// verbosity format (#12078).
    /// </summary>
    public RdsIngestOutcome Plus(RdsIngestOutcome next)
        => new(
            Rows + next.Rows,
            SourceReached || next.SourceReached,
            ForeignZoneLines + next.ForeignZoneLines,
            CsvRecordsDiscarded + next.CsvRecordsDiscarded,
            ForgedCaptures + next.ForgedCaptures,
            RaiseShapedSkipped + next.RaiseShapedSkipped,
            FilesSkipped + next.FilesSkipped,
            ResumeFileMissing || next.ResumeFileMissing,
            StoreMs + next.StoreMs,
            ErrorVerbosityReread || next.ErrorVerbosityReread,
            SlowStatementsDropped + next.SlowStatementsDropped);
}
