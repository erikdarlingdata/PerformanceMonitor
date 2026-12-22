/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// What one AWS-API ingest cycle did: how many rows it stored, and whether it reached the source at all (#3017).
/// A bare row count cannot tell "the AWS API answered and the log held nothing new" from "<see cref="RdsEndpoint.TryParse"/>
/// returned null, no AWS call was made", so the runner would claim a log was empty that nobody opened.
/// <see cref="Rows"/> is only reachable together with <see cref="SourceReached"/>. A refusal (#2633) reaches the runner as
/// an exception and is classified PERMISSIONS, so this covers only a target this transport does not apply to.
/// </summary>
/// <param name="Rows">Rows stored. Always 0 when <paramref name="SourceReached"/> is false.</param>
/// <param name="SourceReached">True when this cycle asked AWS for the source, so a <paramref name="Rows"/> of 0 is a real
/// statement. False when the host is not an RDS or Aurora endpoint and nothing is known about the source.</param>
/// <param name="ForeignZoneLines">#4046 part 1b: lines skipped as stamped in a zone other than the target's UTC
/// <c>log_timezone</c>, the twin of <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ForeignZoneLinesMeasurement"/>.
/// 0 for transports without a zone-stamped prefix and when the setting could not be read.</param>
/// <param name="CsvRecordsDiscarded">#4053 part c1: the sum of the five causes in <see cref="CsvDiscards"/>, for reads whose carry committed, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.CsvRecordsDiscardedMeasurement"/>. 0 outside the csvlog-aware ingestors.</param>
/// <param name="CsvDiscards">#12603: the same discards split by cause, counted only for a read whose carry committed. Its
/// <see cref="CsvDiscardCounts.Total"/> is <paramref name="CsvRecordsDiscarded"/> for the ingestors that report it.</param>
/// <param name="ForgedCaptures">#4053 part c3: captures the plan ingestor's csvlog route skipped because the query id or
/// duration did not match the shape a real <c>auto_explain</c> capture has, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgPlanCaptureCollector.ForgedCaptureMeasurement"/>. 0 outside that ingestor.</param>
/// <param name="RaiseShapedSkipped">#4058 item 1: deadlock-shaped entries skipped because
/// <see cref="PerformanceMonitor.Collectors.PgDeadlockLogParser.IsRaiseShaped"/> found PostgreSQL's own <c>DeadLockReport</c> did not
/// write them, the twin of <see cref="PerformanceMonitor.Collectors.PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement"/>.
/// 0 outside the csvlog-aware deadlock ingestor.</param>
/// <param name="FilesSkipped">#4708: log files that rotated between the file the previous read stopped in and the newest and
/// that no read opened, the twin of <see cref="PerformanceMonitor.Collectors.PgServerLogTail.FilesSkippedByRotationMeasurement"/>.
/// Summed over the cycle's passes.</param>
/// <param name="ResumeFileMissing">#4708: true when the saved or in-memory position names a file RDS does not list, so the cycle
/// fell back to the newest file's last 10,000 lines, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ResumeFileMissingMeasurement"/>.</param>
/// <param name="StoreMs">#9523: milliseconds in the monitoring store (position restore, watermark read, COPY, position save),
/// timed by <see cref="RdsStorePhase"/>. The runner books it as <c>storage_duration_ms</c> and the rest as <c>sql_duration_ms</c>.</param>
/// <param name="ErrorVerbosityReread">#12078: true when a stderr read's entries were in the other format than the
/// <c>log_error_verbosity</c> given (<see cref="PerformanceMonitor.Collectors.PgLogEntryAssembler.SawTheOtherFormat"/>), so the runner
/// re-reads the setting on its next cycle. Only the stderr route of <see cref="RdsLogEventIngestor"/> sets it.</param>
/// <param name="SlowStatementsDropped">#12049: slow-statement rows left out under <see cref="PerformanceMonitor.Collectors.PgSlowStatementCap"/>
/// (shared by the passes of one cycle, #12120), the twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.SlowStatementsDroppedMeasurement"/>. 0 for other ingestors.</param>
/// <param name="ReadGapNote">The run's sentence for a stretch of time it could not read, or null. Only the CPU ingestor sets it.</param>
public readonly record struct RdsIngestOutcome(
    int Rows, bool SourceReached, int ForeignZoneLines = 0, int CsvRecordsDiscarded = 0, int ForgedCaptures = 0,
    int RaiseShapedSkipped = 0, int FilesSkipped = 0, bool ResumeFileMissing = false, long StoreMs = 0,
    bool ErrorVerbosityReread = false, int SlowStatementsDropped = 0, CsvDiscardCounts CsvDiscards = default,
    string? ReadGapNote = null, int UnreadablePlans = 0)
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
        int slowStatementsDropped = 0, CsvDiscardCounts csvDiscards = default, int unreadablePlans = 0)
        => new(rows, true, foreignZoneLines, csvRecordsDiscarded, forgedCaptures, raiseShapedSkipped,
            filesSkipped, resumeFileMissing, ErrorVerbosityReread: errorVerbosityReread,
            SlowStatementsDropped: slowStatementsDropped, CsvDiscards: csvDiscards, UnreadablePlans: unreadablePlans);

    /// <summary>
    /// This cycle's outcome after another read pass (#4708): counts add, the source was reached if either pass reached it,
    /// and a missing resume file or a read in the other verbosity format (#12078) on any pass stays reported.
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
            SlowStatementsDropped + next.SlowStatementsDropped,
            CsvDiscards.Plus(next.CsvDiscards),
            ReadGapNote ?? next.ReadGapNote,
            UnreadablePlans + next.UnreadablePlans);
}
