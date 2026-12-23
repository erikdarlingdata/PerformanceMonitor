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
/// What one AWS-API ingest cycle did: rows stored, and whether it reached the source at all (#3017), so an unopened
/// log is not reported as empty. A refusal (#2633) arrives as an exception (PERMISSIONS), so this covers only a target
/// this transport does not apply to.
/// </summary>
/// <param name="Rows">Rows stored. Always 0 when <paramref name="SourceReached"/> is false.</param>
/// <param name="SourceReached">False when the host is not an RDS or Aurora endpoint.</param>
/// <param name="ForeignZoneLines">#4046: lines skipped as stamped outside the target's UTC <c>log_timezone</c>, the twin
/// of <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ForeignZoneLinesMeasurement"/>. 0 without a
/// zone-stamped prefix or a readable setting.</param>
/// <param name="CsvRecordsDiscarded">#4053: the sum of <see cref="CsvDiscards"/> for committed reads, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.CsvRecordsDiscardedMeasurement"/>.</param>
/// <param name="CsvDiscards">#12603: the same discards by cause, for committed reads. Its
/// <see cref="CsvDiscardCounts.Total"/> is <paramref name="CsvRecordsDiscarded"/>.</param>
/// <param name="ForgedCaptures">#4053: csvlog captures whose query id or duration did not match a real
/// <c>auto_explain</c> one, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgPlanCaptureCollector.ForgedCaptureMeasurement"/>.</param>
/// <param name="RaiseShapedSkipped">#4058: deadlock-shaped entries <c>DeadLockReport</c> did not write
/// (<see cref="PerformanceMonitor.Collectors.PgDeadlockLogParser.IsRaiseShaped"/>), the twin of
/// <see cref="PerformanceMonitor.Collectors.PgDeadlocksCollector.RaiseShapedDeadlocksSkippedMeasurement"/>.</param>
/// <param name="FilesSkipped">#4708: files rotated past unread, summed over passes, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgServerLogTail.FilesSkippedByRotationMeasurement"/>.</param>
/// <param name="ResumeFileMissing">#4708: the saved position's file is not listed, so the newest file's tail was read,
/// the twin of <see cref="PerformanceMonitor.Collectors.PgServerLogTail.ResumeFileMissingMeasurement"/>.</param>
/// <param name="StoreMs">#9523: monitoring-store time (<see cref="RdsStorePhase"/>), booked as
/// <c>storage_duration_ms</c>, the rest as <c>sql_duration_ms</c>.</param>
/// <param name="ErrorVerbosityReread">#12078: stderr entries were in the other format than the given
/// <c>log_error_verbosity</c> (<see cref="PerformanceMonitor.Collectors.PgLogEntryAssembler.SawTheOtherFormat"/>), so
/// the runner re-reads it next cycle. Set only by <see cref="RdsLogEventIngestor"/>'s stderr route.</param>
/// <param name="SlowStatementsDropped">#12049, #12120: rows left out under
/// <see cref="PerformanceMonitor.Collectors.PgSlowStatementCap"/> per cycle, the twin of
/// <see cref="PerformanceMonitor.Collectors.PgLogEventsCollector.SlowStatementsDroppedMeasurement"/>.</param>
/// <param name="ReadGapNote">The run's sentence for time it did not read, or null.</param>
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

    /* #12851: what a failed cycle hands to the next one. StoreMs (a time), and SourceReached, ResumeFileMissing,
       ErrorVerbosityReread and ReadGapNote (the state of one read) stay behind. */
    internal RdsIngestOutcome CountsOnly()
        => new(
            Rows, false, ForeignZoneLines, CsvRecordsDiscarded, ForgedCaptures, RaiseShapedSkipped, FilesSkipped,
            SlowStatementsDropped: SlowStatementsDropped, CsvDiscards: CsvDiscards, UnreadablePlans: UnreadablePlans);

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
