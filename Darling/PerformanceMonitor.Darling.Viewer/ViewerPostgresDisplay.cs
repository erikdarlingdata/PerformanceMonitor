/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Stored PostgreSQL rows projected for the grids (#2530). Pure and WPF-free, so it is testable without a window.
/// <c>-1</c> is the store's not-applicable sentinel and never renders as a number. Absent is not zero, and NULL
/// recurrence is "cannot tell", not "once". Timestamps are naive UTC (<see cref="ViewerTimeHelper.ForDisplay"/>).
/// <c>temp_blks_written</c> stays in blocks: the block size is a server build setting.
/// </summary>
internal static class PgDisplay
{
    /// <summary>The store's not-applicable sentinel. Named rather than repeated, because reading it as a
    /// number anywhere is the defect this class exists to prevent.</summary>
    internal const long NotApplicable = -1;

    /// <summary>What an unmeasured / not-applicable cell shows. An em dash, not "0" and not blank: blank
    /// reads as "nothing here yet" and 0 reads as a measurement.</summary>
    internal const string NotApplicableText = "—";

    /* #6104: the sort keys. Every size, duration, age, count and percent column of the PostgreSQL grids is
       text ("9 MB", "1.2 GB", "1,204"), and a header click on text orders by characters. Each display row
       therefore carries the number its text was made from, under the text member's name plus "Sort", and the
       column's SortMemberPath points at it. The store's -1 not-applicable sentinel and every blank / "not
       tracked" / "unknown" cell become null, in exactly the cases the text shows the dash or words, so a
       missing measurement never sorts as a zero or as a negative number. */

    /// <summary>The number behind a <see cref="Count"/> / <see cref="Bytes"/> / <see cref="Milliseconds"/> /
    /// <see cref="Blocks"/> cell: the value itself, or null for the not-applicable sentinel.</summary>
    internal static long? Raw(long value) => value <= NotApplicable ? null : value;

    /// <summary>The number behind a <see cref="Percent"/> cell, or null where the cell shows the dash.</summary>
    internal static double? PercentValue(long part, long total) => total <= 0 ? null : part * 100.0 / total;

    /// <summary>The number behind a <see cref="ByteDelta"/> cell (signed), or null where the cell shows the dash.</summary>
    internal static long? ByteDeltaRaw(long from, long to) =>
        from <= NotApplicable || to <= NotApplicable ? null : to - from;

    internal static string Bytes(long value)
    {
        if (value <= NotApplicable)
        {
            return NotApplicableText;
        }

        string[] units = { "B", "KB", "MB", "GB", "TB", "PB" };
        double scaled = value;
        var unit = 0;
        while (scaled >= 1024 && unit < units.Length - 1)
        {
            scaled /= 1024;
            unit++;
        }

        /* The unit has to be chosen against the value AS RENDERED, not against the exact quotient. One byte
           short of a megabyte the quotient is 1023.999…, which stays in KB and then rounds to "1024.0 KB" —
           a number expressed in its own next unit, which reads as a typo rather than as a size. Re-check
           once after rounding; one pass is enough, because the second division can only land on 1.0. */
        if (unit < units.Length - 1 && Math.Round(scaled, 1) >= 1024)
        {
            scaled /= 1024;
            unit++;
        }

        return unit == 0
            ? $"{value:N0} B"
            : string.Create(CultureInfo.CurrentCulture, $"{scaled:N1} {units[unit]}");
    }

    /// <summary>A signed byte delta, for the "is this growing" columns. Zero is stated rather than blanked:
    /// "flat" is an answer, and an empty cell would read as "not measured".</summary>
    internal static string ByteDelta(long from, long to)
    {
        if (from <= NotApplicable || to <= NotApplicable)
        {
            return NotApplicableText;
        }

        var delta = to - from;
        return delta == 0 ? "flat" : (delta > 0 ? "+" : "-") + Bytes(Math.Abs(delta));
    }

    /// <summary>A block count, LABELLED as blocks. PostgreSQL's block size is a compile-time setting of
    /// the server, so converting to bytes here would put a fabricated figure next to measured ones.</summary>
    internal static string Blocks(long value) =>
        value <= NotApplicable
            ? NotApplicableText
            : string.Create(CultureInfo.CurrentCulture, $"{value:N0} blocks");

    internal static string Count(long value) =>
        value <= NotApplicable ? NotApplicableText : value.ToString("N0", CultureInfo.CurrentCulture);

    internal static string CountDelta(long from, long to)
    {
        var delta = to - from;
        return delta == 0 ? "flat" : (delta > 0 ? "+" : "") + delta.ToString("N0", CultureInfo.CurrentCulture);
    }

    /// <summary>A duration in microseconds: whole µs under a millisecond, then as <see cref="Milliseconds"/>. Zero reads "0 ms".</summary>
    internal static string Microseconds(double us) =>
        us > 0 && Math.Round(us) < 1000
            ? $"{Math.Max(1, Math.Round(us)):N0} µs"
            : Milliseconds((long)Math.Round(us / 1000));

    /// <summary>A duration in milliseconds, or the not-applicable dash for the <c>-1</c> sentinel.</summary>
    internal static string Milliseconds(long ms)
    {
        if (ms <= NotApplicable)
        {
            return NotApplicableText;
        }

        if (ms < 1000)
        {
            return $"{ms:N0} ms";
        }

        /* #8564: ONE labelled format from a second to many days, the one the Running Jobs tab speaks ("2m 5s", "1h 5m"). The
           clock-style text this replaced ("02:05", "1.08:23:10") put "41 ms" and a bare time in one column, and "02:05" read as
           hours and minutes as easily as minutes and seconds. */
        var span = TimeSpan.FromMilliseconds(ms);
        return span.TotalDays >= 1
            ? string.Create(CultureInfo.CurrentCulture, $"{(long)span.TotalDays}d {span.Hours}h {span.Minutes}m")
            : span.TotalHours >= 1
                ? string.Create(CultureInfo.CurrentCulture, $"{span.Hours}h {span.Minutes}m")
                : span.TotalMinutes >= 1
                    ? string.Create(CultureInfo.CurrentCulture, $"{span.Minutes}m {span.Seconds}s")
                    : string.Create(CultureInfo.CurrentCulture, $"{span.Seconds}s");
    }

    internal static string Timestamp(DateTime? utc) =>
        utc is { } value
            ? ViewerTimeHelper.FormatForDisplay(value, "yyyy-MM-dd HH:mm")
            : string.Empty;

    /// <summary>A percentage of a total, or the dash when the total is zero — which is "nothing happened",
    /// not "0%".</summary>
    internal static string Percent(long part, long total) =>
        total <= 0
            ? NotApplicableText
            : string.Create(CultureInfo.CurrentCulture, $"{part * 100.0 / total:N1}%");

    // ── Vacuum ───────────────────────────────────────────────────────────────────────────────────

    internal sealed class XminRow
    {
        public string Source { get; init; } = "";
        public string IsWinnerText { get; init; } = "";
        public string XminAge { get; init; } = "";
        public string PeakXminAge { get; init; } = "";
        /// <summary>Who set <see cref="PeakXminAge"/>, which can be another holder than <see cref="Holder"/> (#13453).</summary>
        public string PeakHolder { get; init; } = "";
        public string WinnerShare { get; init; } = "";
        public string MeasuredAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="MeasuredAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? MeasuredAtUtc { get; init; }
        public string Holder { get; init; } = "";
        public string Detail { get; init; } = "";
        /// <summary>The number <see cref="XminAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? XminAgeSort { get; init; }
        /// <summary>The number <see cref="PeakXminAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakXminAgeSort { get; init; }
        /// <summary>The number <see cref="WinnerShare"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? WinnerShareSort { get; init; }
    }

    /// <param name="row">One source's current holder and its window figures.</param>
    /// <param name="capturesInWindow">Every successful pg_xmin_horizon capture in the window (<c>DarlingPgXminReader.GetXminCapturesInWindowAsync</c>), not this
    /// source's own row count (#8014). The collector stores nothing on an unheld capture, so a source's own count is only the captures in which it was a
    /// holder: a session that won both of its 2 rows out of 288 captures is not a standing holder.</param>
    internal static XminRow Xmin(DarlingPgXminReader.PgXminRow row, long capturesInWindow) => new()
    {
        Source = row.Source switch
        {
            "session" => "Session",
            "replication_slot" => "Replication slot",
            "replication_slot_catalog" => "Replication slot (catalog)",
            "standby_feedback" => "Standby feedback",
            "prepared_transaction" => "Prepared transaction",
            _ => row.Source,
        },
        IsWinnerText = row.IsWinner ? "yes" : "",
        XminAge = Count(row.XminAge),
        PeakXminAge = Count(row.PeakXminAge),
        PeakHolder = row.PeakHolder ?? "",
        /* The share, not the raw count. A slot that won 58 of 60 captures is a standing problem someone
           needs to own; a session that won twice is a query that ran long and finished. Reporting only the
           current holder makes those two look the same. Over EVERY capture in the window, the denominator
           get_pg_xmin_horizon's pct_of_window_winning uses (#3541 A12, #8014): the source's own row count
           made 2 wins in 2 rows out of 60 captures read "2 of 2". Unclamped, as there: an undercounting log
           shows a share above 100 rather than being rounded into a lie. */
        WinnerShare = capturesInWindow <= 0
            ? NotApplicableText
            : string.Create(CultureInfo.CurrentCulture, $"{row.SamplesAsWinner:N0} of {capturesInWindow:N0} captures"),
        MeasuredAt = Timestamp(row.MeasuredAt),
        MeasuredAtUtc = row.MeasuredAt,
        Holder = row.Holder ?? "",
        Detail = row.Detail ?? "",
        XminAgeSort = Raw(row.XminAge),
        PeakXminAgeSort = Raw(row.PeakXminAge),
        WinnerShareSort = capturesInWindow <= 0 ? null : row.SamplesAsWinner / (double)capturesInWindow,
    };

    internal sealed class AutovacuumRow
    {
        /// <summary>The words of the severity the web page and the MCP read show for this row.</summary>
        public string Severity { get; init; } = "";
        public HealthSeverity SeverityBand { get; init; }
        public string DatabaseName { get; init; } = "";
        public string SchemaName { get; init; } = "";
        public string TableName { get; init; } = "";
        public string AutovacuumState { get; init; } = "";
        public bool AutovacuumDisabled { get; init; }
        public string DeadTuples { get; init; } = "";
        public string VacuumThreshold { get; init; } = "";
        public string ThresholdRatio { get; init; } = "";
        public string DeadTupleTrend { get; init; } = "";
        public string InsertsSinceVacuum { get; init; } = "";
        public string InsertVacuumThreshold { get; init; } = "";
        public string LastVacuum { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastVacuum"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastVacuumUtc { get; init; }
        public string LastAutovacuum { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastAutovacuum"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastAutovacuumUtc { get; init; }
        public string LastAnalyze { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastAnalyze"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastAnalyzeUtc { get; init; }
        public string LastAutoanalyze { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastAutoanalyze"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastAutoanalyzeUtc { get; init; }
        public string AutovacuumCount { get; init; } = "";
        public string LiveTuples { get; init; } = "";
        public string DeadTuplePct { get; init; } = "";
        public string ModsSinceAnalyze { get; init; } = "";
        public string AnalyzeThreshold { get; init; } = "";
        public string TotalSize { get; init; } = "";
        public string MeasuredAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="MeasuredAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? MeasuredAtUtc { get; init; }
        /// <summary>The number <see cref="DeadTuples"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? DeadTuplesSort { get; init; }
        /// <summary>The number <see cref="VacuumThreshold"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? VacuumThresholdSort { get; init; }
        /// <summary>The number <see cref="ThresholdRatio"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? ThresholdRatioSort { get; init; }
        /// <summary>The number <see cref="DeadTupleTrend"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? DeadTupleTrendSort { get; init; }
        /// <summary>The number <see cref="InsertsSinceVacuum"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? InsertsSinceVacuumSort { get; init; }
        /// <summary>The number <see cref="InsertVacuumThreshold"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? InsertVacuumThresholdSort { get; init; }
        /// <summary>The number <see cref="AutovacuumCount"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? AutovacuumCountSort { get; init; }
        /// <summary>The number <see cref="LiveTuples"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? LiveTuplesSort { get; init; }
        /// <summary>The number <see cref="DeadTuplePct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? DeadTuplePctSort { get; init; }
        /// <summary>The number <see cref="ModsSinceAnalyze"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ModsSinceAnalyzeSort { get; init; }
        /// <summary>The number <see cref="AnalyzeThreshold"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? AnalyzeThresholdSort { get; init; }
        /// <summary>The number <see cref="TotalSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TotalSizeSort { get; init; }
    }

    internal static AutovacuumRow Autovacuum(DarlingPgAutovacuumReader.PgAutovacuumRow row) => new()
    {
        Severity = PgSeverityGrades.Words(PgSeverityGrades.Autovacuum(row)),
        SeverityBand = PgSeverityGrades.Band(PgSeverityGrades.Autovacuum(row)),
        DatabaseName = row.DatabaseName ?? "",
        SchemaName = row.SchemaName ?? "",
        TableName = row.TableName ?? "",
        AutovacuumState = row.AutovacuumDisabled ? "DISABLED" : "enabled",
        AutovacuumDisabled = row.AutovacuumDisabled,
        DeadTuples = Count(row.DeadTuples),
        VacuumThreshold = Count(row.VacuumThreshold),
        /* Ratio to the table's OWN threshold, which is what makes a small hot table and a huge cold one
           comparable at all. A never-analyzed table can have threshold 0, where a ratio is undefined
           rather than infinite. */
        ThresholdRatio = DarlingPgAutovacuumReader.WorstThresholdRatio(row) is not { } worst
            ? NotApplicableText
            : string.Create(CultureInfo.CurrentCulture, $"{DarlingPgAutovacuumReader.RoundRatio(worst.Ratio, 1):N1}x") + (worst.IsInserts ? " inserts" : ""),
        /* Climbing dead tuples mean autovacuum is losing; a flat figure well past the threshold usually
           means it is blocked or switched off. Those need different fixes, so the trend is a column rather
           than something to work out from two visits. */
        DeadTupleTrend = CountDelta(row.FirstDeadTuples, row.DeadTuples),
        InsertsSinceVacuum = Count(row.InsertsSinceVacuum),
        /* -1 is no insert trigger. A server that counts inserts (PG13+) has it turned off; an older one has no such rule. */
        InsertVacuumThreshold = row.InsertVacuumThreshold <= NotApplicable
            ? row.InsertsSinceVacuum > NotApplicable ? "off" : "n/a on this version"
            : Count(row.InsertVacuumThreshold),
        /* Manual and automatic runs are separate columns because they answer different questions: a table
           whose only vacuums are manual is one somebody is nursing, and that is a finding about the
           configuration rather than about the workload. */
        LastVacuum = Timestamp(row.LastVacuum),
        LastVacuumUtc = row.LastVacuum,
        LastAutovacuum = Timestamp(row.LastAutovacuum),
        LastAutovacuumUtc = row.LastAutovacuum,
        LastAnalyze = Timestamp(row.LastAnalyze),
        LastAnalyzeUtc = row.LastAnalyze,
        LastAutoanalyze = Timestamp(row.LastAutoanalyze),
        LastAutoanalyzeUtc = row.LastAutoanalyze,
        /* Zero is the finding, not a missing value: a table autovacuum has NEVER processed is the classic
           wraparound route, because relfrozenxid never advances. */
        AutovacuumCount = Count(row.AutovacuumCount),
        LiveTuples = Count(row.LiveTuples),
        /* The dead-tuple SHARE, which is what bloat actually is. The raw count beside a threshold says
           whether vacuum is due; the share says how much of the table is already waste. */
        DeadTuplePct = Percent(row.DeadTuples, row.LiveTuples + row.DeadTuples),
        /* The ANALYZE half of the same story, and it is genuinely separate: a table can be vacuumed on
           schedule and still have statistics old enough to give the planner the wrong row counts. */
        ModsSinceAnalyze = Count(row.ModsSinceAnalyze),
        AnalyzeThreshold = Count(row.AnalyzeThreshold),
        TotalSize = Bytes(row.TotalBytes),
        MeasuredAt = Timestamp(row.MeasuredAt),
        MeasuredAtUtc = row.MeasuredAt,
        DeadTuplesSort = Raw(row.DeadTuples),
        VacuumThresholdSort = Raw(row.VacuumThreshold),
        ThresholdRatioSort = DarlingPgAutovacuumReader.WorstThresholdRatio(row)?.Ratio,
        DeadTupleTrendSort = row.DeadTuples - row.FirstDeadTuples,
        InsertsSinceVacuumSort = Raw(row.InsertsSinceVacuum),
        InsertVacuumThresholdSort = Raw(row.InsertVacuumThreshold),
        AutovacuumCountSort = Raw(row.AutovacuumCount),
        LiveTuplesSort = Raw(row.LiveTuples),
        DeadTuplePctSort = PercentValue(row.DeadTuples, row.LiveTuples + row.DeadTuples),
        ModsSinceAnalyzeSort = Raw(row.ModsSinceAnalyze),
        AnalyzeThresholdSort = Raw(row.AnalyzeThreshold),
        TotalSizeSort = Raw(row.TotalBytes),
    };

    internal sealed class WraparoundRow
    {
        /// <summary>The words of the severity the web page and the MCP read show for this row.</summary>
        public string Severity { get; init; } = "";
        public HealthSeverity SeverityBand { get; init; }
        public string DatabaseName { get; init; } = "";
        public string FrozenXidAge { get; init; } = "";
        public double PctTowardEmergencyVacuum { get; init; }
        public double PctTowardWraparound { get; init; }
        public string XidsRemaining { get; init; } = "";
        public string MinMultiXidAge { get; init; } = "";
        public double PctTowardMultixactEmergency { get; init; }
        public double PctTowardMultixactWraparound { get; init; }
        public string MultiXidsRemaining { get; init; } = "";
        public string FreezeMaxAge { get; init; } = "";
        public string MultixactFreezeMaxAge { get; init; } = "";
        public string WindowPeakFrozenXidAge { get; init; } = "";
        public string WindowPeakMinMultiXidAge { get; init; } = "";
        public string ConnectionsAllowed { get; init; } = "";
        public string MeasuredAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="MeasuredAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? MeasuredAtUtc { get; init; }
        /// <summary>The number <see cref="FrozenXidAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? FrozenXidAgeSort { get; init; }
        /// <summary>The number <see cref="XidsRemaining"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? XidsRemainingSort { get; init; }
        /// <summary>The number <see cref="MinMultiXidAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? MinMultiXidAgeSort { get; init; }
        /// <summary>The number <see cref="MultiXidsRemaining"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? MultiXidsRemainingSort { get; init; }
        /// <summary>The number <see cref="FreezeMaxAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? FreezeMaxAgeSort { get; init; }
        /// <summary>The number <see cref="MultixactFreezeMaxAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? MultixactFreezeMaxAgeSort { get; init; }
        /// <summary>The number <see cref="WindowPeakFrozenXidAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WindowPeakFrozenXidAgeSort { get; init; }
        /// <summary>The number <see cref="WindowPeakMinMultiXidAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WindowPeakMinMultiXidAgeSort { get; init; }
    }

    internal static WraparoundRow Wraparound(DarlingPgWraparoundReader.PgWraparoundRow row) => new()
    {
        Severity = PgSeverityGrades.Words(PgSeverityGrades.Freeze(row)),
        SeverityBand = PgSeverityGrades.Band(PgSeverityGrades.Freeze(row)),
        DatabaseName = row.DatabaseName,
        FrozenXidAge = Count(row.FrozenXidAge),
        PctTowardEmergencyVacuum = Math.Round(row.PctTowardEmergencyVacuum, 1),
        PctTowardWraparound = Math.Round(row.PctTowardWraparound, 1),
        XidsRemaining = Count(row.XidsRemaining),
        MinMultiXidAge = Count(row.MinMultiXidAge),
        PctTowardMultixactEmergency = Math.Round(row.PctTowardMultixactEmergency, 1),
        /* The multixact side has its OWN shutdown ceiling, reached independently of the XID one - a
           workload heavy on row-level share locks or subtransactions gets there first, and nothing on the
           XID columns would say so. */
        PctTowardMultixactWraparound = Math.Round(row.PctTowardMultixactWraparound, 1),
        MultiXidsRemaining = Count(row.MultiXidsRemaining),
        /* The percentages beside these are graded against THIS cluster's settings, not a constant, so the
           settings themselves are a column: two databases at "80% to emergency" are different distances from
           trouble when their freeze_max_age differs, and nothing else on the row would say so. */
        FreezeMaxAge = Count(row.AutovacuumFreezeMaxAge),
        MultixactFreezeMaxAge = Count(row.AutovacuumMultixactFreezeMaxAge),
        WindowPeakFrozenXidAge = Count(row.WindowPeakFrozenXidAge),
        WindowPeakMinMultiXidAge = Count(row.WindowPeakMinMultiXidAge),
        /* datallowconn=false is why a database can sit at 99% of wraparound and never be vacuumed by
           anything that connects to it. It is the finding, not a footnote. */
        ConnectionsAllowed = row.AllowsConnections ? "allowed" : "NOT ALLOWED",
        MeasuredAt = SnapshotTime(row.MeasuredAt),
        MeasuredAtUtc = row.MeasuredAt,
        FrozenXidAgeSort = Raw(row.FrozenXidAge),
        XidsRemainingSort = Raw(row.XidsRemaining),
        MinMultiXidAgeSort = Raw(row.MinMultiXidAge),
        MultiXidsRemainingSort = Raw(row.MultiXidsRemaining),
        FreezeMaxAgeSort = Raw(row.AutovacuumFreezeMaxAge),
        MultixactFreezeMaxAgeSort = Raw(row.AutovacuumMultixactFreezeMaxAge),
        WindowPeakFrozenXidAgeSort = Raw(row.WindowPeakFrozenXidAge),
        WindowPeakMinMultiXidAgeSort = Raw(row.WindowPeakMinMultiXidAge),
    };

    /// <summary>One line of the Freeze floor tables grid (#12133): one of the 20 oldest relations by unfrozen id across all databases.</summary>
    internal sealed class WraparoundTableRow
    {
        public string DatabaseName { get; init; } = "";
        public string Relation { get; init; } = "";
        /// <summary>table, toast or materialized_view, the words the read returns.</summary>
        public string Kind { get; init; } = "";
        /// <summary>The table a TOAST relation belongs to, as schema.table. Blank for any other relation.</summary>
        public string Owner { get; init; } = "";
        public string XidAge { get; init; } = "";
        public long XidAgeSort { get; init; }
        public string MultiXidAge { get; init; } = "";
        public long MultiXidAgeSort { get; init; }
        public string Pages { get; init; } = "";
        public long PagesSort { get; init; }
        /// <summary>"yes" for a temporary relation, which autovacuum cannot clean: a crashed session's leftover is the usual cause.</summary>
        public string Temporary { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
    }

    /// <summary>The Freeze floor tables grid's rows in the order the read returns them, oldest unfrozen id first.</summary>
    internal static List<WraparoundTableRow> WraparoundTables(IEnumerable<DarlingPgWraparoundTablesReader.PgWraparoundTableRow> rows) =>
        rows.Select(r => new WraparoundTableRow
        {
            DatabaseName = r.DatabaseName ?? "",
            Relation = string.IsNullOrEmpty(r.SchemaName) ? r.RelationName ?? "" : r.SchemaName + "." + r.RelationName,
            Kind = r.RelKind switch { "r" => "table", "t" => "toast", "m" => "materialized_view", _ => r.RelKind ?? "" },
            Owner = string.IsNullOrEmpty(r.OwnerTable) ? "" : string.IsNullOrEmpty(r.OwnerSchema) ? r.OwnerTable : r.OwnerSchema + "." + r.OwnerTable,
            XidAge = r.XidAge is long x ? x.ToString("N0", CultureInfo.CurrentCulture) : "",
            XidAgeSort = r.XidAge ?? -1,
            MultiXidAge = r.MultixidAge is long m ? m.ToString("N0", CultureInfo.CurrentCulture) : "",
            MultiXidAgeSort = r.MultixidAge ?? -1,
            Pages = r.RelPages is long p ? p.ToString("N0", CultureInfo.CurrentCulture) : "",
            PagesSort = r.RelPages ?? -1,
            Temporary = r.IsTemp == true ? "yes" : "",
            CaptureTime = SnapshotTime(r.CapturedAt),
            CaptureTimeUtc = r.CapturedAt,
        }).ToList();

    // ── Waits, I/O, replication ──────────────────────────────────────────────────────────────────

    internal sealed class WaitRow
    {
        public string WaitType { get; init; } = "";
        public string WaitEvent { get; init; } = "";
        public string TotalWaits { get; init; } = "";
        public double TotalWaitTimeMs { get; init; }
        public double AvgWaitTimeMs { get; init; }
        /// <summary>The number <see cref="TotalWaits"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TotalWaitsSort { get; init; }
    }

    internal static WaitRow Wait(DarlingPgWaitReader.PgWaitRow row) => new()
    {
        WaitType = row.WaitType,
        WaitEvent = row.WaitEvent,
        TotalWaits = Count(row.TotalWaits),
        TotalWaitTimeMs = Math.Round(row.TotalWaitTimeMs, 1),
        AvgWaitTimeMs = Math.Round(row.AvgWaitTimeMs, 3),
        TotalWaitsSort = Raw(row.TotalWaits),
    };

    internal sealed class IoRow
    {
        public string BackendType { get; init; } = "";
        public string ObjectType { get; init; } = "";
        public string Context { get; init; } = "";

        /// <summary>What this context MEANS, from the shared reader — the one copy the MCP surface also
        /// prints. Shown as the Context cell's tooltip rather than a column: it is a paragraph, and it is
        /// the dimension with no SQL Server counterpart, so an operator meeting `bulkread` for the first
        /// time needs it and one who knows it does not want it eating the grid.</summary>
        public string ContextMeaning { get; init; } = "";

        public string Reads { get; init; } = "";
        public double? ReadTimeMs { get; init; }

        /// <summary>Per-read latency — the figure that separates "a lot of I/O" from "slow I/O", which have
        /// completely different remedies.</summary>
        public string AvgReadMs { get; init; } = "";

        public string Hits { get; init; } = "";

        /// <summary>A hit ratio scoped to THIS combination, the only scope where it means anything: a
        /// server-wide ratio averages bulkread's deliberate misses together with normal-context ones and
        /// understates both.</summary>
        public string HitPct { get; init; } = "";

        /// <summary>This combination's share of the window's total read TIME — how the grid's order was
        /// decided, made legible. A row at 4% of the reads and 60% of the read time is the finding.</summary>
        public string PctOfTotalReadTime { get; init; } = "";

        public string Extends { get; init; } = "";
        public string ExtendTimeMs { get; init; } = "";
        public string Evictions { get; init; } = "";
        public string Reuses { get; init; } = "";
        public string Writes { get; init; } = "";
        public string WriteTimeMs { get; init; } = "";
        /// <summary>The per-operation block size. PostgreSQL 18 removed it, so it reads "N/A" there rather
        /// than 0 — on 18 a read is no longer one block and there is no single size to report.</summary>
        public string OpSize { get; init; } = "";

        /// <summary>Bytes actually moved. MEASURED on PostgreSQL 18, which reports byte totals directly;
        /// below 18 it is count x block size, which is exact there because one operation moves one block.
        /// The two are not the same quantity — 18's vectored reads make the old estimate undercount by an
        /// order of magnitude — so the estimate says so in the cell rather than passing for a
        /// measurement.</summary>
        public string ReadVolume { get; init; } = "";

        public string WriteVolume { get; init; } = "";
        public string StatsReset { get; init; } = "";
        /// <summary>The UTC instant <see cref="StatsReset"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? StatsResetUtc { get; init; }
        /// <summary>The number <see cref="Reads"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ReadsSort { get; init; }
        /// <summary>The number <see cref="AvgReadMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? AvgReadMsSort { get; init; }
        /// <summary>The number <see cref="Hits"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? HitsSort { get; init; }
        /// <summary>The number <see cref="HitPct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? HitPctSort { get; init; }
        /// <summary>The number <see cref="PctOfTotalReadTime"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? PctOfTotalReadTimeSort { get; init; }
        /// <summary>The number <see cref="Extends"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ExtendsSort { get; init; }
        /// <summary>The number <see cref="ExtendTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? ExtendTimeMsSort { get; init; }
        /// <summary>The number <see cref="Evictions"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? EvictionsSort { get; init; }
        /// <summary>The number <see cref="Reuses"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ReusesSort { get; init; }
        /// <summary>The number <see cref="Writes"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WritesSort { get; init; }
        /// <summary>The number <see cref="WriteTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? WriteTimeMsSort { get; init; }
        /// <summary>The number <see cref="OpSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? OpSizeSort { get; init; }
        /// <summary>The number <see cref="ReadVolume"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ReadVolumeSort { get; init; }
        /// <summary>The number <see cref="WriteVolume"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WriteVolumeSort { get; init; }
    }

    /// <summary>
    /// Projects the whole I/O result at once, because two of its columns are SHARES of the window and a
    /// per-row projection cannot compute a denominator it never sees. Ordering the grid by read time and
    /// then not saying what share that is leaves the reader to divide by hand.
    /// </summary>
    internal static List<IoRow> IoRows(IReadOnlyList<DarlingPgIoReader.PgIoRow> rows, DarlingPgIoTiming.Summary timing)
    {
        ArgumentNullException.ThrowIfNull(rows);

        var times = DarlingPgIoReader.PgIoTimes.Of(rows, timing.OnThroughout, timing);
        var totalReadTime = rows.Sum(r => r.ReadTimeMs);
        /* The read ranks by read time, which cannot rank rows that do not show it. */
        var ranked = times.Timed ? rows.AsEnumerable() : rows.OrderByDescending(r => r.Reads);
        return ranked.Select(r => Io(r, totalReadTime, times)).ToList();
    }

    /// <summary>What the grid's times rest on: why there are none, or the part of the window whose setting is not known. Null when neither applies.</summary>
    internal static string? IoTimingNote(IReadOnlyList<DarlingPgIoReader.PgIoRow> rows, DarlingPgIoTiming.Summary timing)
    {
        if (rows.Count == 0)
        {
            return null;
        }

        var times = DarlingPgIoReader.PgIoTimes.Of(rows, timing.OnThroughout, timing);
        var unknown = timing.UnknownSentence(t => Timestamp(t));
        var wal = rows.Any(r => r.IsWal && (!times.Timed || (r.Reads > 0 && times.ReadMs(r) is null) || (r.Writes > 0 && times.WriteMs(r) is null)))
            ? "WAL rows follow track_wal_io_timing instead, and show a time only when one was recorded."
            : null;
        var partly = rows.Any(times.ReadsPartlyTimed)
            ? "Avg read counts only the reads with a recorded time. An hour in which timing was switched can count all of its reads."
            : null;
        string?[] parts = times.PartOnly
            ? [timing.ChangeSentence(t => Timestamp(t)) ?? unknown + " It was off in the rest, and times were recorded all the same.",
                "These rows cover both sides of that, so no time is shown.", wal, partly]
            : times.Timed ? [unknown, wal, partly]
            : timing.Known ? ["No read, write or extend time is shown because track_io_timing is off.", unknown, wal, partly]
            : ["No data file time was recorded.", unknown, wal, partly];
        var note = string.Join(" ", parts.Where(p => p is not null));
        return note.Length == 0 ? null : note;
    }

    /// <summary>A byte volume. Null is an operation this row does not count, or a server without byte counters.</summary>
    private static string Volume(DarlingPgIoReader.PgIoRow row, decimal? bytes) =>
        bytes is not { } value ? "not measured" : Bytes((long)value) + (row.AnyBytesTracked ? "" : " (est.)");

    internal static IoRow Io(DarlingPgIoReader.PgIoRow row, double totalReadTimeMs = 0, DarlingPgIoReader.PgIoTimes? times = null)
    {
        times ??= new DarlingPgIoReader.PgIoTimes(Timed: true, PartOnly: false);
        var (readMs, writeMs, extendMs) = (times.ReadMs(row), row.WriteCountersTracked ? times.WriteMs(row) : null, times.ExtendMs(row));
        var share = times.Timed && totalReadTimeMs > 0 ? readMs / totalReadTimeMs * 100 : null;
        var avgReadMs = times.AvgReadMs(row);
        return new()
        {
            BackendType = row.BackendType ?? "",
            ObjectType = row.ObjectType ?? "",
            Context = row.Context ?? "",
            ContextMeaning = DarlingPgIoReader.ContextMeaning(row.Context),
            Reads = Count(row.Reads),
            ReadTimeMs = readMs is { } read ? Math.Round(read, 1) : null,
            AvgReadMs = avgReadMs is { } avg ? string.Create(CultureInfo.CurrentCulture, $"{avg:N3}") : NotApplicableText,
            Hits = Count(row.Hits),
            HitPct = Percent(row.Hits, row.Hits + row.Reads),
            PctOfTotalReadTime = share is { } pct ? string.Create(CultureInfo.CurrentCulture, $"{pct:N1}%") : NotApplicableText,
            Extends = Count(row.Extends),
            ExtendTimeMs = extendMs is { } extend ? string.Create(CultureInfo.CurrentCulture, $"{Math.Round(extend, 1):N1}") : NotApplicableText,
            Evictions = Count(row.Evictions),
            Reuses = Count(row.Reuses),
            /* "not tracked", not 0. On Aurora the whole pg_stat_io write side is NULL because backends there
               do not write data files, and the read carries WriteCountersTracked precisely so this cell can
               tell that apart from a server that wrote nothing. */
            Writes = row.WriteCountersTracked ? Count(row.Writes) : "not tracked",
            WriteTimeMs = !row.WriteCountersTracked ? "not tracked"
                : writeMs is { } write ? Math.Round(write, 1).ToString("N1", CultureInfo.CurrentCulture)
                : NotApplicableText,
            OpSize = row.AnyBytesTracked ? "N/A" : Bytes(row.OpBytes),
            /* Measured beats derived, and the estimate is labelled rather than silently equated with one.
               "not measured" is the third state: a server with neither op_bytes nor the 18 columns, which is
               not the same as having moved no bytes. */
            ReadVolume = Volume(row, row.ReadVolume),
            WriteVolume = Volume(row, row.WriteVolume),
            StatsReset = Timestamp(row.StatsReset),
            StatsResetUtc = row.StatsReset,
            ReadsSort = Raw(row.Reads),
            AvgReadMsSort = avgReadMs,
            HitsSort = Raw(row.Hits),
            HitPctSort = PercentValue(row.Hits, row.Hits + row.Reads),
            PctOfTotalReadTimeSort = share,
            ExtendsSort = Raw(row.Extends),
            ExtendTimeMsSort = extendMs is { } extendSort ? Math.Round(extendSort, 1) : null,
            EvictionsSort = Raw(row.Evictions),
            ReusesSort = Raw(row.Reuses),
            WritesSort = row.WriteCountersTracked ? Raw(row.Writes) : null,
            WriteTimeMsSort = writeMs is { } writeSort ? Math.Round(writeSort, 1) : null,
            OpSizeSort = row.AnyBytesTracked ? null : Raw(row.OpBytes),
            ReadVolumeSort = (long?)row.ReadVolume,
            WriteVolumeSort = (long?)row.WriteVolume,
        };
    }

    internal sealed class SlotRow
    {
        /// <summary>The words of the severity the web page and the MCP read show for this row.</summary>
        public string Severity { get; init; } = "";
        public HealthSeverity SeverityBand { get; init; }
        public string SlotName { get; init; } = "";
        public string SlotType { get; init; } = "";
        public string ActiveText { get; init; } = "";
        public string WalStatus { get; init; } = "";
        public string RetainedWal { get; init; } = "";
        public string RetainedWalTrend { get; init; } = "";
        public string SafeWalSize { get; init; } = "";
        public string XminAge { get; init; } = "";
        public string CatalogXminAge { get; init; } = "";
        public string InactiveSince { get; init; } = "";
        /// <summary>The UTC instant <see cref="InactiveSince"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? InactiveSinceUtc { get; init; }
        public string DatabaseName { get; init; } = "";
        public string Plugin { get; init; } = "";
        public string InvalidationReason { get; init; } = "";

        /// <summary>The stored <c>conflicting</c> flag: a logical slot whose needed rows were vacuumed away
        /// by a recovery conflict. It is a DIFFERENT failure from invalidation-by-WAL-size and needs a
        /// different response (the subscriber must be re-created either way, but the cause is
        /// <c>hot_standby_feedback</c> rather than <c>max_slot_wal_keep_size</c>), so it is its own column
        /// rather than folded into the invalidation reason.</summary>
        public string Conflicting { get; init; } = "";

        /* #12755: what decoding cost the slot in the window. */
        public string DecodedBytes { get; init; } = "";
        public long? DecodedBytesSort { get; init; }
        public string SpilledBytes { get; init; } = "";
        public long? SpilledBytesSort { get; init; }
        public string SpilledShare { get; init; } = "";
        public double? SpilledShareSort { get; init; }
        public string StreamedBytes { get; init; } = "";
        public long? StreamedBytesSort { get; init; }
        public string SpillTxns { get; init; } = "";
        public long? SpillTxnsSort { get; init; }
        public string CounterRestarts { get; init; } = "";
        public long? CounterRestartsSort { get; init; }
        /// <summary>Why a logical slot has no decoding figures. Empty otherwise.</summary>
        public string Decoding { get; init; } = "";

        public string MeasuredAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="MeasuredAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? MeasuredAtUtc { get; init; }
        public bool IsInvalidated { get; init; }
        public bool IsInactive { get; init; }
        /// <summary>The number <see cref="RetainedWal"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? RetainedWalSort { get; init; }
        /// <summary>The number <see cref="RetainedWalTrend"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? RetainedWalTrendSort { get; init; }
        /// <summary>The number <see cref="SafeWalSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? SafeWalSizeSort { get; init; }
        /// <summary>The number <see cref="XminAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? XminAgeSort { get; init; }
        /// <summary>The number <see cref="CatalogXminAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? CatalogXminAgeSort { get; init; }
    }

    internal static SlotRow Slot(DarlingPgSlotReader.PgSlotRow row)
    {
        /* Null figures go to the formatters as the not-applicable sentinel, so a slot with no figures never shows a 0. */
        var decoding = row.Decoding;
        var share = DarlingPgSlotReader.SpilledShare(decoding?.SpillBytes, decoding?.TotalBytes) * 100;
        var restarts = decoding is { CounterResets: > 0 } ? decoding.CounterResets : NotApplicable;
        return new()
        {
            SlotName = row.SlotName,
            Severity = PgSeverityGrades.Words(PgSeverityGrades.Slot(row)),
            SeverityBand = PgSeverityGrades.Band(PgSeverityGrades.Slot(row)),
            SlotType = row.SlotType ?? "",
            ActiveText = row.IsActive ? "active" : "inactive",
            WalStatus = row.WalStatus ?? "",
            RetainedWal = Bytes(row.RetainedWalBytes),
            RetainedWalTrend = ByteDelta(row.FirstRetainedWalBytes, row.RetainedWalBytes),
            SafeWalSize = Bytes(row.SafeWalSizeBytes),
            XminAge = Count(row.XminAge),
            CatalogXminAge = Count(row.CatalogXminAge),
            InactiveSince = Timestamp(row.InactiveSince),
            InactiveSinceUtc = row.InactiveSince,
            DatabaseName = row.DatabaseName ?? "",
            Plugin = row.Plugin ?? "",
            InvalidationReason = row.InvalidationReason ?? "",
            Conflicting = row.Conflicting ? "CONFLICTING" : "",
            MeasuredAt = SnapshotTime(row.MeasuredAt),
            MeasuredAtUtc = row.MeasuredAt,
            /* An invalidated slot has already lost its WAL: the replica behind it needs rebuilding, and that
               is a different day from an inactive slot that is merely accumulating. A CONFLICTING slot is in
               the same category — its subscriber cannot continue — so it shares the highlight even though the
               cause and the fix are different. */
            IsInvalidated = !string.IsNullOrEmpty(row.InvalidationReason)
                            || row.Conflicting
                            || string.Equals(row.WalStatus, "lost", StringComparison.OrdinalIgnoreCase),
            IsInactive = !row.IsActive,
            RetainedWalSort = Raw(row.RetainedWalBytes),
            RetainedWalTrendSort = ByteDeltaRaw(row.FirstRetainedWalBytes, row.RetainedWalBytes),
            SafeWalSizeSort = Raw(row.SafeWalSizeBytes),
            XminAgeSort = Raw(row.XminAge),
            CatalogXminAgeSort = Raw(row.CatalogXminAge),
            DecodedBytes = Bytes(decoding?.TotalBytes ?? NotApplicable),
            DecodedBytesSort = decoding?.TotalBytes,
            SpilledBytes = Bytes(decoding?.SpillBytes ?? NotApplicable),
            SpilledBytesSort = decoding?.SpillBytes,
            SpilledShare = share is { } pct ? pct.ToString("N1", CultureInfo.CurrentCulture) + "%" : NotApplicableText,
            SpilledShareSort = share,
            StreamedBytes = Bytes(decoding?.StreamBytes ?? NotApplicable),
            StreamedBytesSort = decoding?.StreamBytes,
            SpillTxns = Count(decoding?.SpillTxns ?? NotApplicable),
            SpillTxnsSort = decoding?.SpillTxns,
            CounterRestarts = Count(restarts),
            CounterRestartsSort = Raw(restarts),
            Decoding = DarlingPgSlotReader.DecodingNote(row.SlotType, decoding) ?? "",
        };
    }

    // ── Activity ─────────────────────────────────────────────────────────────────────────────────

    internal sealed class ChainRow
    {
        public string CapturedAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="CapturedAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? CapturedAtUtc { get; init; }
        public int RootPid { get; init; }

        /// <summary>The collector's synthetic backend id, which is what "seen as root" is counted on — pids
        /// are reused, so two captures agreeing on a pid are not necessarily the same backend. <c>0</c> is
        /// the vanished-blocker sentinel and shows as unknown rather than as an id.</summary>
        public string RootBackendId { get; init; } = "";

        public string Databases { get; init; } = "";
        public int TotalVictims { get; init; }
        public int DirectVictims { get; init; }
        public string Depth { get; init; } = "";
        public string WorstVictimWait { get; init; } = "";
        public string RootState { get; init; } = "";
        public string RootXactDuration { get; init; } = "";
        public string RootUsername { get; init; } = "";
        public string RootApplicationName { get; init; } = "";
        public string SamplesAsRoot { get; init; } = "";
        public string RootQuery { get; init; } = "";
        public string WorstVictimQuery { get; init; } = "";
        public string Caveats { get; init; } = "";
        /// <summary>The number <see cref="RootBackendId"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? RootBackendIdSort { get; init; }
        /// <summary>The number <see cref="Depth"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? DepthSort { get; init; }
        /// <summary>The number <see cref="WorstVictimWait"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WorstVictimWaitSort { get; init; }
        /// <summary>The number <see cref="RootXactDuration"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? RootXactDurationSort { get; init; }
        /// <summary>The number <see cref="SamplesAsRoot"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? SamplesAsRootSort { get; init; }
    }

    internal static ChainRow Chain(DarlingPgBlockingReader.PgBlockingChainRow row)
    {
        var caveats = new List<string>();
        if (row.RootPid == 0)
        {
            caveats.Add(PgBlockingTreeBuilder.PreparedTransactionAction);
        }
        if (row.ChainMayBeTruncated)
        {
            caveats.Add("chain hit the 32-level walk cap");
        }
        if (row.QueryTextMayBeTruncated)
        {
            caveats.Add("query text truncated at track_activity_query_size");
        }

        return new ChainRow
        {
            CapturedAt = Timestamp(row.CapturedAt),
            CapturedAtUtc = row.CapturedAt,
            RootPid = row.RootPid,
            RootBackendId = row.RootBackendId == 0
                ? "unknown"
                : row.RootBackendId.ToString("N0", CultureInfo.CurrentCulture),
            Databases = string.Join(", ", row.Databases.Where(d => !string.IsNullOrEmpty(d))),
            TotalVictims = row.TotalVictims,
            DirectVictims = row.DirectVictims,
            Depth = row.MaxDepth.ToString(CultureInfo.CurrentCulture) + (row.ChainMayBeTruncated ? " (capped)" : ""),
            WorstVictimWait = Milliseconds(row.WorstVictimWaitMs),
            /* idle in transaction is the state worth naming on its own: the root is not running anything,
               so nothing will finish and release the lock without intervention. */
            RootState = row.RootIsIdleInTransaction ? "idle in transaction" : row.RootState ?? "",
            RootXactDuration = Milliseconds(row.RootXactDurationMs),
            RootUsername = row.RootUsername ?? "",
            RootApplicationName = row.RootApplicationName ?? "",
            /* NULL is "cannot tell" — the blocker's own row had already left pg_stat_activity, so it landed
               on the collector's synthetic backend id and counting it would conflate unrelated incidents. */
            SamplesAsRoot = row.SamplesAsRoot is { } samples
                ? string.Create(CultureInfo.CurrentCulture, $"{samples:N0} {(samples == 1 ? "capture" : "captures")}")
                : "unknown",
            RootQuery = row.RootQuery ?? "",
            WorstVictimQuery = row.WorstVictimQuery ?? "",
            Caveats = string.Join("; ", caveats),
            RootBackendIdSort = row.RootBackendId == 0 ? null : row.RootBackendId,
            DepthSort = row.MaxDepth,
            WorstVictimWaitSort = Raw(row.WorstVictimWaitMs),
            RootXactDurationSort = Raw(row.RootXactDurationMs),
            SamplesAsRootSort = row.SamplesAsRoot,
        };
    }

    internal sealed class CycleRow
    {
        public string CapturedAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="CapturedAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? CapturedAtUtc { get; init; }
        public int ParticipantCount { get; init; }
        public string Pids { get; init; } = "";
        public string DatabaseName { get; init; } = "";
        public string ApplicationName { get; init; } = "";
        public int BlockedBehindCount { get; init; }
        public string BlockedBehindPids { get; init; } = "";
    }

    internal static CycleRow Cycle(DarlingPgBlockingReader.PgBlockingCycleRow row) => new()
    {
        CapturedAt = Timestamp(row.CapturedAt),
        CapturedAtUtc = row.CapturedAt,
        ParticipantCount = row.ParticipantCount,
        Pids = string.Join(", ", row.Pids),
        DatabaseName = row.DatabaseName ?? "",
        ApplicationName = row.ApplicationName ?? "",
        BlockedBehindCount = row.BlockedBehindCount,
        BlockedBehindPids = string.Join(", ", row.BlockedBehindPids),
    };

    internal sealed class StatementRow
    {
        /// <summary>A string, not a number. PostgreSQL <c>queryid</c> is an <c>int8</c> that routinely
        /// exceeds 2^53, and rendering it through anything that rounds is the one field whose entire
        /// purpose is joining back to <c>pg_stat_statements</c> (#2548).</summary>
        public string QueryId { get; init; } = "";

        /// <summary>The database OID, which is half the grain of this read — one queryid appears once per
        /// database it ran in, and two rows with the same statement text are not a duplicate.</summary>
        public string DatabaseId { get; init; } = "";

        /// <summary>#12050: the first 16 bytes of the sha256 of the normalized text, the same in every database and on every server. Blank where the text is withheld or not stored yet.</summary>
        public string StatementFingerprint { get; init; } = "";
        /// <summary>#12201: the statement's top sampled waits as the web grid's Top Waits column words them (or the words for why there are none). Not sortable: it is a ranking in text.</summary>
        public string TopWaits { get; init; } = "";

        public string Calls { get; init; } = "";
        public string TotalExecTimeMs { get; init; } = "";
        public string AvgExecTimeMs { get; init; } = "";
        public double MaxExecTimeMs { get; init; }
        public string RowsReturned { get; init; } = "";

        /// <summary>Buffer-cache hit share for this statement, over BOTH cache tiers Aurora reports — the
        /// shared buffers and the Optimized Read cache — against both miss sources. Reported as one ratio
        /// rather than four block counters, which are the same fact in a form nobody reads correctly.</summary>
        public string CacheHitPct { get; init; } = "";

        public string TempRead { get; init; } = "";
        public string TempWritten { get; init; } = "";
        public string PeakMemory { get; init; } = "";
        public string WalWritten { get; init; } = "";

        /// <summary>The window's JIT compile time in milliseconds (#12054), not-applicable where the source reported none (pg_stat_statements before 1.10), so a statement that never compiled (0.0) reads differently from one whose server cannot say.</summary>
        public string JitTimeMs { get; init; } = "";
        public string JitFunctions { get; init; } = "";

        /// <summary>The standard deviation of the window's execution times (#12054), not-applicable where no sample carried one (pg_stat_statements before 1.8).</summary>
        public string StddevExecTimeMs { get; init; } = "";
        public string QueryText { get; init; } = "";
        /// <summary>The number <see cref="QueryId"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? QueryIdSort { get; init; }
        /// <summary>The number <see cref="Calls"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? CallsSort { get; init; }
        /// <summary>The number <see cref="TotalExecTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TotalExecTimeMsSort { get; init; }
        /// <summary>The number <see cref="AvgExecTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? AvgExecTimeMsSort { get; init; }
        /// <summary>The number <see cref="RowsReturned"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? RowsReturnedSort { get; init; }
        /// <summary>The number <see cref="CacheHitPct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? CacheHitPctSort { get; init; }
        /// <summary>The number <see cref="TempRead"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TempReadSort { get; init; }
        /// <summary>The number <see cref="TempWritten"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TempWrittenSort { get; init; }
        /// <summary>The number <see cref="PeakMemory"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakMemorySort { get; init; }
        /// <summary>The number <see cref="WalWritten"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? WalWrittenSort { get; init; }
        /// <summary>The number <see cref="JitTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash.</summary>
        public double? JitTimeMsSort { get; init; }
        /// <summary>The number <see cref="JitFunctions"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash.</summary>
        public long? JitFunctionsSort { get; init; }
        /// <summary>The number <see cref="StddevExecTimeMs"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash.</summary>
        public double? StddevExecTimeMsSort { get; init; }
    }

    internal static StatementRow Statement(DarlingPgStatementReader.PgStatementRow row) => new()
    {
        QueryId = row.QueryId.ToString(CultureInfo.InvariantCulture),
        /* #7731: the name, else "database <id>" with no thousands separator on the id (an oid is an identifier, not a count). */
        DatabaseId = row.DatabaseName ?? string.Create(CultureInfo.InvariantCulture, $"database {row.DatabaseId}"),
        StatementFingerprint = row.StatementFingerprint ?? string.Empty,
        TopWaits = TopWaitsText(row.TopWaits),
        Calls = Count(row.Calls),
        TotalExecTimeMs = Count(row.TotalExecTimeMs),
        AvgExecTimeMs = row.Calls <= 0
            ? NotApplicableText
            : string.Create(CultureInfo.CurrentCulture, $"{row.TotalExecTimeMs / (double)row.Calls:N1}"),
        MaxExecTimeMs = Math.Round(row.MaxExecTimeMs, 1),
        RowsReturned = Count(row.RowsReturned),
        /* #2625: the Aurora-only halves are NULL on a self-hosted target, where there is no Optimized
           Reads tier and no storage volume to read from. Treating them as zero would still produce a
           NUMBER here — a cache-hit ratio computed over shared blocks alone, presented in the same column
           as Aurora's four-way one, with nothing saying the two mean different things. So the ratio is
           computed only when the split is present, and reads as not-applicable when it is not. */
        CacheHitPct = row.OrcacheBlocksHit is { } orcacheHit && row.StorageBlocksRead is { } storageRead
            ? Percent(
                row.SharedBlocksHit + orcacheHit,
                row.SharedBlocksHit + orcacheHit + row.SharedBlocksRead + storageRead)
            : NotApplicableText,
        /* BLOCKS, and labelled as such — both of them. The block size is a compile-time setting of the
           server, so multiplying by an assumed 8kB would put a fabricated byte count next to real ones.
           Temp READ sits beside temp written because a spill that is written and never read back is a
           different (and cheaper) event than one the query then re-reads. */
        TempRead = Blocks(row.TempBlocksRead),
        TempWritten = Blocks(row.TempBlocksWritten),
        /* Aurora-only too: core PostgreSQL has no per-statement peak-memory figure at all, so this is
           not-applicable rather than a zero-byte grant. */
        PeakMemory = row.MaxPeakMemBytes is { } peak ? Bytes(peak) : NotApplicableText,
        WalWritten = row.WalBytes is { } wal ? Bytes(wal) : NotApplicableText,
        /* #12054: NULL is "this server cannot tell" (pg_stat_statements before 1.10 has no JIT columns, before 1.8 no deviation), shown as not-applicable and never as 0. */
        JitTimeMs = row.JitTimeMs is { } jitTime ? string.Create(CultureInfo.CurrentCulture, $"{jitTime:N1}") : NotApplicableText,
        JitFunctions = row.JitFunctions is { } jitFunctions ? Count(jitFunctions) : NotApplicableText,
        StddevExecTimeMs = row.StddevExecTimeMs is { } stddev ? string.Create(CultureInfo.CurrentCulture, $"{stddev:N1}") : NotApplicableText,
        /* Null is "no text captured for this queryid yet" — text refreshes hourly, and a major-version
           upgrade re-keys every queryid — which is a different statement from an empty query. */
        QueryText = row.IsServiceStatement
            ? "[Performance Monitor's own statement] " + row.QueryText
            : row.QueryText ?? "(statement text not captured yet)",
        QueryIdSort = row.QueryId,
        CallsSort = Raw(row.Calls),
        TotalExecTimeMsSort = Raw(row.TotalExecTimeMs),
        AvgExecTimeMsSort = row.Calls <= 0 ? null : row.TotalExecTimeMs / (double)row.Calls,
        RowsReturnedSort = Raw(row.RowsReturned),
        CacheHitPctSort = row.OrcacheBlocksHit is { } orcacheSort && row.StorageBlocksRead is { } storageSort ? PercentValue(row.SharedBlocksHit + orcacheSort, row.SharedBlocksHit + orcacheSort + row.SharedBlocksRead + storageSort) : null,
        TempReadSort = Raw(row.TempBlocksRead),
        TempWrittenSort = Raw(row.TempBlocksWritten),
        PeakMemorySort = row.MaxPeakMemBytes is { } peakSort ? Raw(peakSort) : null,
        WalWrittenSort = row.WalBytes is { } walSort ? Raw(walSort) : null,
        JitTimeMsSort = row.JitTimeMs,
        JitFunctionsSort = row.JitFunctions is { } jitFunctionsSort ? Raw(jitFunctionsSort) : null,
        StddevExecTimeMsSort = row.StddevExecTimeMs,
    };

    /// <summary>
    /// #12201: the Top Waits cell, worded as the web grid words it (<c>pg-activity.js</c>, #12055): "Type:Event share%" for each of the statement's top events, comma separated, "CPU" for the
    /// running-not-waiting sample, and for a statement with no events the words for why (No samples, Sampler off, Unreadable), never a blank that reads as "no waits". Null (the read was not made) is the dash.
    /// </summary>
    internal static string TopWaitsText(DarlingPgWaitSamplingReader.StatementTopWaits? waits)
    {
        if (waits is null)
        {
            return NotApplicableText;
        }

        if (waits.Top.Count == 0 || waits.Samples is not > 0)
        {
            return waits.Status switch
            {
                /* "ok" with no events or a total of 0 cannot come out of StatementWaitsRead.For (it drops zero-sample events, #12055), and if it ever did it is
                   still a statement with nothing sampled, never the dash that means the read was not made. */
                "no_samples" or "ok" => "No samples",
                "sampler_off" => "Sampler off",
                "unreadable" => "Unreadable",
                _ => NotApplicableText,
            };
        }

        var total = waits.Samples.Value;
        return string.Join(", ", waits.Top.Select(w =>
        {
            var label = w.EventType == "CPU"
                ? "CPU"
                : string.Join(":", new[] { w.EventType, w.Event }.Where(part => !string.IsNullOrEmpty(part)));
            if (label.Length == 0)
            {
                label = "Unknown";
            }

            return string.Create(CultureInfo.CurrentCulture, $"{label} {Math.Round((double)w.SampleCount / total * 100, 1):N1}%");
        }));
    }

    /// <summary>
    /// #12055: the one line under the statement grid when Performance Insights holds waits for the window (the web twin is the line under Top Query Shapes). It says the rows exist,
    /// never that Performance Insights is on, and is null when the probe found none or failed.
    /// </summary>
    internal static string? InsightsNotJoinedNote(DarlingPgWaitSamplingReader.StatementWaitsRead? waits) =>
        waits?.InsightsRows == true
            ? "Performance Insights has waits for this window. The Top Waits here are the sampler's, and the Performance Insights waits of one statement are in its query detail (double-click the row)."
            : null;

    /// <summary>#12050: one row of the "By statement" grid, a statement fingerprint summed over the server's databases (the web twin is <c>group_by=fingerprint</c>).</summary>
    internal sealed class StatementFingerprintRow
    {
        public string Fingerprint { get; init; } = "";
        public string DatabaseCount { get; init; } = "";
        public string Calls { get; init; } = "";
        public string TotalExecTimeMs { get; init; } = "";
        public string AvgExecTimeMs { get; init; } = "";
        public double MaxExecTimeMs { get; init; }
        public string PctOfTime { get; init; } = "";
        public string RowsReturned { get; init; } = "";
        /// <summary>The databases with enough calls to count (<see cref="PgFingerprintSignal.MinCalls"/>), blank with fewer than two of them.</summary>
        public string FastestDatabaseAvg { get; init; } = "";
        public string SlowestDatabaseAvg { get; init; } = "";
        public string SlowestToFastest { get; init; } = "";
        public string QueryText { get; init; } = "";
        public long? CallsSort { get; init; }
        public long? TotalExecTimeMsSort { get; init; }
        public double? AvgExecTimeMsSort { get; init; }
        public double? PctOfTimeSort { get; init; }
        public long? RowsReturnedSort { get; init; }
        public double? SlowestToFastestSort { get; init; }
    }

    internal static List<StatementFingerprintRow> StatementFingerprints(DarlingPgStatementReader.PgFingerprintGroupPage page) =>
        page.Rows.Select(row => StatementFingerprint(row, page.WindowTotalExecTimeMs)).ToList();

    internal static StatementFingerprintRow StatementFingerprint(DarlingPgStatementReader.PgFingerprintGroupRow row, long windowTotalMs)
    {
        /* The spread is blank, not 0 and not 1, when fewer than two databases ran the statement enough times to compare: the same rule as the web read's null. */
        var spread = row.FastestMeanMs is > 0 && row.SlowestMeanMs is { } slowest ? slowest / row.FastestMeanMs.Value : (double?)null;
        return new StatementFingerprintRow
        {
            Fingerprint = row.StatementFingerprint,
            DatabaseCount = Count(row.DatabaseCount),
            Calls = Count(row.Calls),
            TotalExecTimeMs = Count(row.TotalExecTimeMs),
            AvgExecTimeMs = row.Calls <= 0
                ? NotApplicableText
                : string.Create(CultureInfo.CurrentCulture, $"{row.TotalExecTimeMs / (double)row.Calls:N1}"),
            MaxExecTimeMs = Math.Round(row.MaxExecTimeMs, 1),
            PctOfTime = Percent(row.TotalExecTimeMs, windowTotalMs),
            RowsReturned = Count(row.RowsReturned),
            FastestDatabaseAvg = row.FastestMeanMs is { } fast ? string.Create(CultureInfo.CurrentCulture, $"{fast:N1}") : string.Empty,
            SlowestDatabaseAvg = row.SlowestMeanMs is { } slow ? string.Create(CultureInfo.CurrentCulture, $"{slow:N1}") : string.Empty,
            SlowestToFastest = spread is { } x ? string.Create(CultureInfo.CurrentCulture, $"{x:N1}x") : string.Empty,
            QueryText = row.IsServiceStatement
                ? "[Performance Monitor's own statement] " + row.QueryText
                : row.QueryText ?? "(statement text not captured yet)",
            CallsSort = Raw(row.Calls),
            TotalExecTimeMsSort = Raw(row.TotalExecTimeMs),
            AvgExecTimeMsSort = row.Calls <= 0 ? null : row.TotalExecTimeMs / (double)row.Calls,
            PctOfTimeSort = PercentValue(row.TotalExecTimeMs, windowTotalMs),
            RowsReturnedSort = Raw(row.RowsReturned),
            SlowestToFastestSort = spread,
        };
    }

    /// <summary>
    /// #12050: what the "By statement" grid says when it has no rows. Null when it has rows. When per-query rows exist but none carries a fingerprint
    /// (the text is withheld by the sensitive filter or not stored yet), the grid is empty for that reason and the note says it and names the way back.
    /// </summary>
    internal static string? StatementFingerprintEmptyNote(DarlingPgStatementReader.PgFingerprintGroupPage page, int perQueryRowCount) =>
        page.Rows.Count > 0
            ? null
            : perQueryRowCount > 0
                ? "No statement with a fingerprint ran in this window: every statement's text is withheld by the sensitive filter or not stored yet (text is fetched hourly). Untick By statement to see them by query ID."
                : null;

    internal sealed class FunctionRow
    {
        /// <summary>schema.name(arguments), which keeps overloads apart.</summary>
        public string Function { get; init; } = "";
        public string DatabaseName { get; init; } = "";
        public string Language { get; init; } = "";
        public string Calls { get; init; } = "";
        public string SelfTimeMs { get; init; } = "";
        public string SelfSharePct { get; init; } = "";
        public string TotalTimeMs { get; init; } = "";
        public string AvgSelfMs { get; init; } = "";
        public string AvgTotalMs { get; init; } = "";
        public string LastSeen { get; init; } = "";
        public string Caveats { get; init; } = "";
        public long CallsSort { get; init; }
        public double SelfTimeMsSort { get; init; }
        public double? SelfSharePctSort { get; init; }
        public double TotalTimeMsSort { get; init; }
        public double? AvgSelfMsSort { get; init; }
        public double? AvgTotalMsSort { get; init; }
        public DateTime LastSeenUtc { get; init; }
    }

    /// <summary>#12757: the Functions grid's rows. Self share is of every active function's self time, as in <c>get_pg_top_functions</c>.</summary>
    internal static List<FunctionRow> FunctionRows(DarlingPgFunctionStatsReader.PgFunctionPage page)
    {
        return page.Rows.Select(r =>
        {
            var share = page.SelfSharePct(r);
            var avgSelf = r.Calls > 0 ? r.SelfTimeMs / r.Calls : (double?)null;
            var avgTotal = r.Calls > 0 ? r.TotalTimeMs / r.Calls : (double?)null;
            return new FunctionRow
            {
                Function = (string.IsNullOrEmpty(r.SchemaName) ? "" : r.SchemaName + ".") + r.FunctionName + "(" + r.IdentityArguments + ")",
                DatabaseName = r.DatabaseName,
                Language = r.LanguageName,
                Calls = Count(r.Calls),
                SelfTimeMs = string.Create(CultureInfo.CurrentCulture, $"{r.SelfTimeMs:N1}"),
                SelfSharePct = share is { } s ? string.Create(CultureInfo.CurrentCulture, $"{s:N1}%") : NotApplicableText,
                TotalTimeMs = string.Create(CultureInfo.CurrentCulture, $"{r.TotalTimeMs:N1}"),
                AvgSelfMs = avgSelf is { } a ? string.Create(CultureInfo.CurrentCulture, $"{a:N3}") : NotApplicableText,
                AvgTotalMs = avgTotal is { } t ? string.Create(CultureInfo.CurrentCulture, $"{t:N3}") : NotApplicableText,
                LastSeen = Timestamp(r.LastSeen),
                Caveats = r.CounterReset ? "counters restarted in window" : "",
                CallsSort = r.Calls,
                SelfTimeMsSort = r.SelfTimeMs,
                SelfSharePctSort = share,
                TotalTimeMsSort = r.TotalTimeMs,
                AvgSelfMsSort = avgSelf,
                AvgTotalMsSort = avgTotal,
                LastSeenUtc = r.LastSeen,
            };
        }).ToList();
    }

    /// <summary>An empty Functions grid when the setting's read failed (#13660).</summary>
    internal const string FunctionsSettingUnreadNote = "No function activity in this window. Whether track_functions is on is not known, because its read failed.";

    /// <summary>#12757: what the Functions grid says when it has no rows. <c>track_functions = none</c> records nothing, which is not the same as nothing ran.</summary>
    internal static string FunctionsEmptyNote(string? trackFunctions) => trackFunctions switch
    {
        "none" => "track_functions is none on this server, so PostgreSQL records no function statistics. Set it to pl (PL/pgSQL and other "
            + "procedural languages) or all (also SQL and C functions). It takes a configuration reload, not a restart.",
        null => "No function activity in this window. The track_functions setting has not been collected for this server.",
        _ => $"No function was called in this window (track_functions is {trackFunctions}). A function needs two captures before its activity is counted.",
    };

    /* #12769: connections. The words here are the web's (pages/server-tabs/pg-activity.js). */
    internal const string ConnectionRedactedNote =
        "Some session states and client addresses are hidden from the monitoring login. Grant it pg_read_all_stats to see them.";

    internal const string ConnectionNoRateNote =
        "No new sessions rate in this window. PostgreSQL 14 and later count new sessions, and a rate needs two captures no more than 5 minutes apart.";

    /// <summary>The ceiling a chart may draw: null when there is none, it leaves no slot, or it is stale at the window's end.</summary>
    internal static long? UsableCeiling(DarlingPgConnectionStatsReader.PgConnectionCeiling? ceiling, DateTime endUtc) =>
        ceiling is { Usable: > 0 } && endUtc - ceiling.CollectedUtc <= TimeSpan.FromDays(DarlingPgConnectionStatsReader.CeilingFreshDays)
            ? ceiling.Usable
            : null;

    internal sealed record ConnectionLine(string Label, double[] Times, double[] Values);

    /// <summary>The ceiling as a number in the chart's note, so it does not scale the axis. Empty when there is none.</summary>
    internal static string UsableCeilingNote(long? usableCeiling) =>
        usableCeiling is { } ceiling ? $"Usable ceiling: {Count(ceiling)} connections." : "";

    /// <summary>Connections by state.</summary>
    internal static List<ConnectionLine> ConnectionStateLines(
        IReadOnlyList<DarlingPgConnectionStatsReader.PgConnectionTrendPoint> points)
    {
        var lines = new List<ConnectionLine>();
        if (points.Count == 0)
        {
            return lines;
        }

        var times = points.Select(p => p.CollectionTimeUtc.ToOADate()).ToArray();
        ConnectionLine Line(string label, Func<DarlingPgConnectionStatsReader.PgConnectionTrendPoint, double> value) =>
            new(label, times, points.Select(value).ToArray());

        lines.Add(Line("Active", p => p.Active));
        lines.Add(Line("Idle", p => p.Idle));
        lines.Add(Line("Idle in transaction", p => p.IdleInTransaction));
        lines.Add(Line("Hidden", p => p.Hidden));
        lines.Add(Line("Other", p => p.Other));
        return lines;
    }

    /// <summary>New sessions per minute. Empty when no point has a rate.</summary>
    internal static List<ConnectionLine> ConnectionRateLines(IReadOnlyList<DarlingPgConnectionStatsReader.PgConnectionTrendPoint> points) =>
        points.Any(p => p.NewSessionsPerMinute is not null)
            ? new List<ConnectionLine>
            {
                new("New sessions/min", points.Select(p => p.CollectionTimeUtc.ToOADate()).ToArray(),
                    points.Select(p => p.NewSessionsPerMinute ?? double.NaN).ToArray()),
            }
            : new List<ConnectionLine>();

    internal sealed class ConnectionRow
    {
        public string Name { get; init; } = "";
        public string Connections { get; init; } = "";
        public string NewConnections { get; init; } = "";
        public string LongIdle { get; init; } = "";
        public string MaxStateSeconds { get; init; } = "";
        public string Peak { get; init; } = "";
        public string PeakTime { get; init; } = "";
        public long ConnectionsSort { get; init; }
        public long NewConnectionsSort { get; init; }
        public long LongIdleSort { get; init; }
        public long? MaxStateSecondsSort { get; init; }
        public long PeakSort { get; init; }
        public DateTime PeakTimeUtc { get; init; }
    }

    internal static List<ConnectionRow> ConnectionRows(IReadOnlyList<DarlingPgConnectionStatsReader.PgConnectionGroup> groups) =>
        groups.Select(g => new ConnectionRow
        {
            Name = g.Name,
            Connections = Count(g.Connections),
            NewConnections = Count(g.NewConnections),
            LongIdle = Count(g.LongIdleConnections),
            MaxStateSeconds = g.MaxStateSeconds is { } seconds ? DurationText(seconds) : NotApplicableText,
            Peak = Count(g.PeakConnections),
            PeakTime = Timestamp(g.PeakTimeUtc),
            ConnectionsSort = g.Connections,
            NewConnectionsSort = g.NewConnections,
            LongIdleSort = g.LongIdleConnections,
            MaxStateSecondsSort = g.MaxStateSeconds,
            PeakSort = g.PeakConnections,
            PeakTimeUtc = g.PeakTimeUtc,
        }).ToList();

    internal sealed class SessionEndingRow
    {
        public string DatabaseName { get; init; } = "";
        public string Sessions { get; init; } = "";
        public string Abandoned { get; init; } = "";
        public string Fatal { get; init; } = "";
        public string Killed { get; init; } = "";
        public long? SessionsSort { get; init; }
        public long? AbandonedSort { get; init; }
        public long? FatalSort { get; init; }
        public long? KilledSort { get; init; }
    }

    private static string? WithFullStop(string? text) =>
        string.IsNullOrWhiteSpace(text) || text.TrimEnd()[^1] is '.' or '!' or '?' ? text : text.TrimEnd() + ".";

    /// <summary>The note over the Session Endings rows. Databases with no count at all are said to miss it.</summary>
    internal static string SessionEndingsNote(IReadOnlyList<SessionEndingRow> rows) =>
        rows.All(r => r.SessionsSort is null && r.AbandonedSort is null && r.FatalSort is null && r.KilledSort is null)
            ? "The session counts are missing. Only PostgreSQL 14 and later keep them."
            : "PostgreSQL 14 and later count these.";

    /// <summary>What the sequence note adds when a sequence has too short a history for Days Left, empty when none has.</summary>
    internal static string SequenceRateNote(IReadOnlyList<DarlingPgSequenceCapacityReader.PgSequenceRow> rows) =>
        rows.Any(r => r.Readable != false && r.Cycle != true && (r.FirstAt is not { } first || r.CapturedAt - first < PgSequenceHeadroom.MinRateSpan))
            ? " Days Left needs a longer range. Capacity Forecast uses a week."
            : "";

    /// <summary>Sessions and how they ended, per database, most endings first. Before PostgreSQL 14 the counters are null and show a dash.</summary>
    internal static List<SessionEndingRow> SessionEndingRows(IReadOnlyList<DarlingPgDatabaseReader.PgDatabaseCounterRow> counters)
    {
        static string Cell(long? value) => value is { } v ? Count(v) : NotApplicableText;

        return counters
            .Where(c => c.DatabaseName is not null)
            .OrderByDescending(c => (c.SessionsAbandoned ?? 0) + (c.SessionsFatal ?? 0) + (c.SessionsKilled ?? 0))
            .ThenBy(c => c.DatabaseName, StringComparer.Ordinal)
            .Select(c => new SessionEndingRow
            {
                DatabaseName = c.DatabaseName!,
                Sessions = Cell(c.Sessions),
                Abandoned = Cell(c.SessionsAbandoned),
                Fatal = Cell(c.SessionsFatal),
                Killed = Cell(c.SessionsKilled),
                SessionsSort = c.Sessions,
                AbandonedSort = c.SessionsAbandoned,
                FatalSort = c.SessionsFatal,
                KilledSort = c.SessionsKilled,
            })
            .ToList();
    }

    internal sealed class DatabaseRow
    {
        public string DatabaseName { get; init; } = "";
        public string TempFiles { get; init; } = "";
        public string TempBytes { get; init; } = "";
        public string Deadlocks { get; init; } = "";
        public string CacheHitPct { get; init; } = "";
        public string XactCommit { get; init; } = "";
        public string XactRollback { get; init; } = "";
        public string RollbackPct { get; init; } = "";
        public int SampleCount { get; init; }

        /// <summary>The window's peak of connected backends (V133 <c>numbackends</c>), the one LEVEL in a row
        /// of differenced counters. "not sampled" when no row in the window carried the column — a pre-V133
        /// history — rather than 0, which would read as an idle database.</summary>
        public string PeakNumbackends { get; init; } = "";

        /// <summary>The stored <c>stats_reset</c> timestamp. Shown beside the caveat that counts resets in
        /// the window, because "reset once" and "reset at 14:02" send you to different places.</summary>
        public string StatsReset { get; init; } = "";
        /// <summary>The UTC instant <see cref="StatsReset"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? StatsResetUtc { get; init; }

        public string Caveats { get; init; } = "";
        /// <summary>The number <see cref="TempFiles"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TempFilesSort { get; init; }
        /// <summary>The number <see cref="TempBytes"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TempBytesSort { get; init; }
        /// <summary>The number <see cref="Deadlocks"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? DeadlocksSort { get; init; }
        /// <summary>The number <see cref="CacheHitPct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? CacheHitPctSort { get; init; }
        /// <summary>The number <see cref="XactCommit"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? XactCommitSort { get; init; }
        /// <summary>The number <see cref="XactRollback"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? XactRollbackSort { get; init; }
        /// <summary>The number <see cref="RollbackPct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? RollbackPctSort { get; init; }
        /// <summary>The number <see cref="PeakNumbackends"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakNumbackendsSort { get; init; }
    }

    internal static DatabaseRow Database(DarlingPgDatabaseReader.PgDatabaseRow row)
    {
        var caveats = new List<string>();
        /* Every total beside it is a LOWER BOUND when the counters were reset inside the window, so this
           has to sit on the row rather than in a footnote nobody reads. */
        if (row.StatsResetCount > 0)
        {
            caveats.Add($"counters reset {row.StatsResetCount}x in window");
        }
        if (row.CounterRewindCount > 0)
        {
            caveats.Add($"counters rewound {row.CounterRewindCount}x");
        }

        return new DatabaseRow
        {
            /* PostgreSQL's NULL-name row is the shared relations row, labelled as the MCP reads label it (#12246). */
            DatabaseName = row.DatabaseName ?? DarlingPgDatabaseReader.SharedRelationsLabel,
            TempFiles = Count(row.TempFiles),
            TempBytes = Bytes(row.TempBytes),
            Deadlocks = Count(row.Deadlocks),
            CacheHitPct = Percent(row.BlksHit, row.BlksHit + row.BlksRead),
            XactCommit = Count(row.XactCommit),
            XactRollback = Count(row.XactRollback),
            RollbackPct = Percent(row.XactRollback, row.XactCommit + row.XactRollback),
            SampleCount = row.SampleCount,
            PeakNumbackends = row.PeakNumbackends is { } backends ? Count(backends) : NotSampledText,
            StatsReset = Timestamp(row.StatsReset),
            StatsResetUtc = row.StatsReset,
            Caveats = string.Join("; ", caveats),
            TempFilesSort = Raw(row.TempFiles),
            TempBytesSort = Raw(row.TempBytes),
            DeadlocksSort = Raw(row.Deadlocks),
            CacheHitPctSort = PercentValue(row.BlksHit, row.BlksHit + row.BlksRead),
            XactCommitSort = Raw(row.XactCommit),
            XactRollbackSort = Raw(row.XactRollback),
            RollbackPctSort = PercentValue(row.XactRollback, row.XactCommit + row.XactRollback),
            PeakNumbackendsSort = row.PeakNumbackends is { } backendsSort ? Raw(backendsSort) : null,
        };
    }

    /// <summary>What a column shows when the store never carried the value for these rows — distinct from
    /// <see cref="NotApplicableText"/>, which says the engine has no such figure. A pre-V133 row has no
    /// <c>numbackends</c> because nobody wrote it, not because PostgreSQL lacks one.</summary>
    internal const string NotSampledText = "not sampled";

    internal sealed class TableBloatRow
    {
        public string DatabaseName { get; init; } = "";
        public string SchemaName { get; init; } = "";
        public string TableName { get; init; } = "";
        public string HeapSize { get; init; } = "";

        /// <summary>The estimate, or the not-applicable dash when it was SUPPRESSED. Never the raw number
        /// with a caption beside it: a percentage rendered in a grid cell is read as a measurement whatever
        /// text sits next to it, and this one can be 81 percentage points wrong.</summary>
        public string BloatEstimate { get; init; } = "";

        public string BloatPctEstimate { get; init; } = "";

        /// <summary>The MEASURED fallback, from the server's own counters and needing no width model.
        /// Always populated, so a suppressed estimate still leaves the row saying something true.</summary>
        public string DeadTuplePct { get; init; } = "";

        public string ToastSize { get; init; } = "";
        public string IndexSize { get; init; } = "";
        public string HeapGrowth { get; init; } = "";

        /// <summary>Why the estimate is or is not shown, in a few words. The full reason is in the MCP
        /// read; this is what fits in a column and still stops somebody acting on a blank.</summary>
        public string Confidence { get; init; } = "";

        public bool EstimateSuppressed { get; init; }

        /// <summary>Only ever true for an estimate that was PUBLISHED - a suppressed row has no percentage
        /// to be high, and painting it red would assert the very thing the suppression denies.</summary>
        public bool IsHighBloat { get; init; }
        /// <summary>The number <see cref="HeapSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? HeapSizeSort { get; init; }
        /// <summary>The number <see cref="BloatEstimate"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? BloatEstimateSort { get; init; }
        /// <summary>The number <see cref="BloatPctEstimate"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? BloatPctEstimateSort { get; init; }
        /// <summary>The number <see cref="DeadTuplePct"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? DeadTuplePctSort { get; init; }
        /// <summary>The number <see cref="ToastSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ToastSizeSort { get; init; }
        /// <summary>The number <see cref="IndexSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? IndexSizeSort { get; init; }
        /// <summary>The number <see cref="HeapGrowth"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? HeapGrowthSort { get; init; }
    }

    /// <summary>
    /// Projects one bloat row. Suppression is <see cref="DarlingPgTableBloatReader.EstimateIsUnpublishable"/>, the MCP
    /// read's call, so the two surfaces cannot disagree.
    /// </summary>
    internal static TableBloatRow TableBloat(DarlingPgTableBloatReader.PgTableBloatRow row)
    {
        var suppressed = DarlingPgTableBloatReader.EstimateIsUnpublishable(row);

        var confidence = row.EstimateUnavailable
            ? "no column statistics - check the monitoring login can SELECT this table"
            : row.LiveTuples < 0
                ? "never analyzed - no row count to compare against"
                : row.LastAnalyzed is null
                    ? "no record of the last ANALYZE - ANALYZE this table, then re-read"
                    : suppressed
                        ? "statistics stale - ANALYZE this table, then re-read"
                        : row.PgstattupleAvailable
                            ? "estimate; confirm exactly with pgstattuple"
                            : "estimate; pgstattuple is not installed here";

        return new TableBloatRow
        {
            DatabaseName = row.DatabaseName ?? "",
            SchemaName = row.SchemaName ?? "",
            TableName = row.TableName ?? "",
            HeapSize = Bytes(row.HeapBytes),
            BloatEstimate = suppressed ? NotApplicableText : Bytes(row.BloatBytesEstimate),
            BloatPctEstimate = suppressed
                ? NotApplicableText
                : string.Create(CultureInfo.CurrentCulture, $"{row.BloatPctEstimate:N2}%"),
            DeadTuplePct = row.LiveTuples < 0
                ? NotApplicableText
                : Percent(row.DeadTuples, row.LiveTuples + row.DeadTuples),
            ToastSize = Bytes(row.ToastBytes),
            IndexSize = Bytes(row.IndexBytes),
            HeapGrowth = ByteDelta(row.FirstHeapBytes, row.HeapBytes),
            Confidence = confidence,
            EstimateSuppressed = suppressed,
            IsHighBloat = !suppressed && row.BloatPctEstimate >= 50m,
            HeapSizeSort = Raw(row.HeapBytes),
            BloatEstimateSort = suppressed ? null : Raw(row.BloatBytesEstimate),
            BloatPctEstimateSort = suppressed ? null : (double)row.BloatPctEstimate,
            DeadTuplePctSort = row.LiveTuples < 0 ? null : PercentValue(row.DeadTuples, row.LiveTuples + row.DeadTuples),
            ToastSizeSort = Raw(row.ToastBytes),
            IndexSizeSort = Raw(row.IndexBytes),
            HeapGrowthSort = ByteDeltaRaw(row.FirstHeapBytes, row.HeapBytes),
        };
    }

    internal sealed class IndexUsageRow
    {
        public string DatabaseName { get; init; } = "";
        public string SchemaName { get; init; } = "";
        public string TableName { get; init; } = "";

        /// <summary>
        /// <c>schema.table</c> for the Table column, so same-named tables in two schemas stay apart (#3576). Bare name when
        /// the schema is empty.
        /// </summary>
        public string FullName => string.IsNullOrEmpty(SchemaName) ? TableName : $"{SchemaName}.{TableName}";

        public string IndexName { get; init; } = "";
        public string IndexSize { get; init; } = "";
        public string ScansInWindow { get; init; } = "";
        /// <summary>The cell tooltip (#8915): says why the windowed count is a dash. Empty when the count is known.</summary>
        public string ScansInWindowNote { get; init; } = "";

        /// <summary>The server's own lifetime counter, shown BESIDE the windowed figure rather than
        /// instead of it: they answer different questions, and an operator who checks in psql must not
        /// find this grid appearing to contradict the server.</summary>
        public string TotalScans { get; init; } = "";

        public string LastScan { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastScan"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastScanUtc { get; init; }
        public string BlockAccesses { get; init; } = "";
        public int SampleCount { get; init; }

        /// <summary>The short form of the droppability answer. Deliberately phrased as an answer to a
        /// question rather than as an instruction: no cell in this grid ever reads "drop it".</summary>
        public string Droppability { get; init; } = "";

        public string IndexDefinition { get; init; } = "";
        public bool IsInvalid { get; init; }

        /// <summary>Unscanned AND unblocked AND watched long enough - all three, so the amber never lands
        /// on a constraint index or on one we have only just met.</summary>
        public bool IsUnscanned { get; init; }
        /// <summary>The number <see cref="IndexSize"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? IndexSizeSort { get; init; }
        /// <summary>The number <see cref="ScansInWindow"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? ScansInWindowSort { get; init; }
        /// <summary>The number <see cref="TotalScans"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? TotalScansSort { get; init; }
        /// <summary>The number <see cref="BlockAccesses"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? BlockAccessesSort { get; init; }
    }

    internal static IndexUsageRow IndexUsage(DarlingPgIndexUsageReader.PgIndexUsageRow row)
    {
        var blocked = row.IsPrimaryKey || row.SupportsConstraint || row.IsUnique || row.IsReplicaIdentity || row.IsAttached == true;
        var unscanned = row.IsValid && !blocked && row.ScansInWindow == 0 && row.SampleCount >= 2;

        var droppability = !row.IsValid
            ? "INVALID - never used by the planner, still maintained by writes"
            : row.IsPrimaryKey
                ? "no - backs the PRIMARY KEY"
                : blocked
                    ? row.IsReplicaIdentity
                        ? "no - is the REPLICA IDENTITY"
                        : row.SupportsConstraint
                            ? "no - backs a constraint"
                            : row.IsAttached == true
                                ? "no - attached to the partitioned table's index, only that one can be dropped"
                                : "no - UNIQUE, dropping it removes the uniqueness it enforces"
                    : row.SampleCount < 2
                        ? "too early to say - only one sample"
                        : row.ScansInWindow > 0
                            ? "in use this window"
                            : row.IsPartial
                                ? "candidate - but PARTIAL, check the predicate still matches"
                                : row.IsExpression
                                    ? "candidate - but EXPRESSION, check the expression still matches"
                                    : "candidate - widen the window past your slowest job first";

        return new IndexUsageRow
        {
            DatabaseName = row.DatabaseName ?? "",
            SchemaName = row.SchemaName ?? "",
            TableName = row.TableName ?? "",
            IndexName = row.IndexName ?? "",
            IndexSize = Bytes(row.IndexBytes),
            /* #8915: null is unknown (fewer than two samples), shown as the dash, never as a zero. */
            ScansInWindowNote = row.ScansInWindow is null ? "Needs two samples: this index has been read once, so there is no windowed count yet. The Lifetime Scans column still has the server's own count." : "",
            ScansInWindow = row.ScansInWindow is long windowed ? Count(windowed) : NotApplicableText,
            TotalScans = Count(row.TotalScans),
            /* NULL means two different things - PostgreSQL 15 and below do not record it at all, and on
               16+ it is an index never scanned since the reset - so the dash stands for "not recorded"
               rather than being filled with a fabricated date. The MCP read spells out which. */
            LastScan = Timestamp(row.LastScan),
            LastScanUtc = row.LastScan,
            BlockAccesses = Count(row.BlocksHit + row.BlocksRead),
            SampleCount = row.SampleCount,
            Droppability = droppability,
            IndexDefinition = row.IndexDefinition ?? "",
            IsInvalid = !row.IsValid,
            IsUnscanned = unscanned,
            IndexSizeSort = Raw(row.IndexBytes),
            ScansInWindowSort = row.ScansInWindow is long windowedSort ? Raw(windowedSort) : null,
            TotalScansSort = Raw(row.TotalScans),
            BlockAccessesSort = Raw(row.BlocksHit + row.BlocksRead),
        };
    }

    // ── Session states ───────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// How long a session idle in transaction and pinning nothing sits before amber: it holds a connection and locks.
    /// Copy of <c>DarlingMcpPgSessionStatesTools.IdleWithoutHorizonAttentionMs</c>, kept equal by a test.
    /// </summary>
    internal const long IdleWithoutHorizonAttentionMs = 5 * 60 * 1000;

    /// <summary>What the horizon-age cell shows for the <c>-1</c> sentinel. WORDS, not the em dash the rest
    /// of this class uses for a missing measurement, and that difference is the entire feature: -1 here is a
    /// positive finding — this session pinned nothing — and the dash would file it under "not measured",
    /// which is the reading that gets a harmless session killed.</summary>
    internal const string PinsNothingText = "pins nothing";

    internal sealed class SessionStateRow
    {
        public int Pid { get; init; }

        /// <summary>The collector's synthetic (backend_start, pid) identity, shown because a pid alone is
        /// not one: pids are reused, and this is the id that matches the same backend on the blocking
        /// grid.</summary>
        public long BackendId { get; init; }

        public string DatabaseName { get; init; } = "";
        public string Username { get; init; } = "";
        public string ApplicationName { get; init; } = "";
        public string ClientAddr { get; init; } = "";
        public string BackendType { get; init; } = "";
        public string LastState { get; init; } = "";
        public string LastWait { get; init; } = "";

        /// <summary>The leading SQL keyword, whitelisted at collection. Not a truncation of the statement:
        /// pg_stat_activity.query carries literal parameter values, so no raw text is stored anywhere.</summary>
        public string LastCommandTag { get; init; } = "";

        /// <summary>The normalised statement identity, to join against the Activity tab's query grid. Blank
        /// rather than 0 when absent — PostgreSQL 13 has no such column, and on 14+ it is NULL whenever
        /// compute_query_id is off, neither of which is a query whose id happens to be zero.</summary>
        public string LastQueryId { get; init; } = "";

        /// <summary>#7428: the captured statement text for the Statement column, or "(statement text not captured yet)" until the hourly capture reaches the id. Empty for id 0 and for a null id, which name no statement. Derived, so it is not the reader's LastQueryText column.</summary>
        public string StatementText { get; init; } = "";

        /// <summary><b>The column this panel exists for.</b> An age in transactions, and the words in
        /// <see cref="PinsNothingText"/> when the session held neither a snapshot nor a transaction id in
        /// any sample.</summary>
        public string PeakHorizonAge { get; init; } = "";

        public string PeakXminAge { get; init; } = "";
        public string PeakXidAge { get; init; } = "";
        public string PeakXactDuration { get; init; } = "";
        public string PeakStateDuration { get; init; } = "";
        public string PeakQueryDuration { get; init; } = "";

        /// <summary>How long the BACKEND has existed, against how long it has held its transaction. The
        /// pair separates two bugs that look identical in the transaction duration alone: a connection
        /// created ten minutes ago that has been idle in transaction for all ten is a pool handing out a
        /// session nobody finished with; a three-day-old worker that has held one for ten minutes is a
        /// code path that forgot to commit.</summary>
        public string BackendAge { get; init; } = "";

        /// <summary>How often this session was the oldest holder, as a fraction of the samples that saw it —
        /// never a bare count. One sighting in a hundred is normal write traffic; ninety-eight in a hundred
        /// is the reason vacuum reclaims nothing, and a count alone cannot tell them apart.</summary>
        public string HorizonHoldShare { get; init; } = "";

        public string IdleInTransactionShare { get; init; } = "";
        public int SampleCount { get; init; }
        public string FirstSeenAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="FirstSeenAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? FirstSeenAtUtc { get; init; }
        public string LastSeenAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastSeenAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastSeenAtUtc { get; init; }

        /// <summary>What the rest of the instance looked like in this backend's most recent sample. Two
        /// idle-in-transaction sessions out of six connections is a different server from two out of four
        /// thousand, and the row cannot be read without it.</summary>
        public string InstanceContext { get; init; } = "";

        /// <summary>Every qualifier on the row in one column — redaction, and a capture that hit the
        /// collector's per-capture cap so the stored set is a worst-first sample of a larger one.</summary>
        public string Caveats { get; init; } = "";

        /// <summary>Sustained holder: the red. Only ever true for a session seen holding the oldest xmin
        /// across at least <see cref="DarlingPgSessionStatesReader.SustainedHolderSampleShare"/> of the samples that saw it, at a peak
        /// horizon age of at least <see cref="DarlingPgSessionStatesReader.MinSustainedHolderHorizonAge"/>, so a passing
        /// sighting — which every write transaction produces — and a short writer caught at each sample are not painted as a cause.</summary>
        public bool IsSustainedHorizonHolder { get; init; }

        /// <summary>Idle in transaction past the attention threshold: the amber. A different finding from
        /// the red rather than a weaker one — the red is a session PROVEN to be setting the horizon, this
        /// is one holding a connection and its locks for minutes, so the two must never share a colour.
        /// <para>Not gated on whether it pinned anything: <c>is_horizon_holder</c> means OLDEST on the
        /// instance, so several real long transactions can each take turns being oldest and none of them
        /// reach the red. The horizon columns say separately whether this one pinned.</para></summary>
        public bool IsLongIdleTransaction { get; init; }

        /// <summary>The row's state columns came back NULL because the monitoring login lacks pg_monitor.
        /// Not a severity: nothing on this row is a trustworthy observation about the database, and painting
        /// it either healthy or critical would invent one.</summary>
        public bool StateUnknown { get; init; }
        /// <summary>The number <see cref="LastQueryId"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? LastQueryIdSort { get; init; }
        /// <summary>The number <see cref="PeakHorizonAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakHorizonAgeSort { get; init; }
        /// <summary>The number <see cref="PeakXminAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakXminAgeSort { get; init; }
        /// <summary>The number <see cref="PeakXidAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakXidAgeSort { get; init; }
        /// <summary>The number <see cref="PeakXactDuration"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakXactDurationSort { get; init; }
        /// <summary>The number <see cref="PeakStateDuration"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakStateDurationSort { get; init; }
        /// <summary>The number <see cref="PeakQueryDuration"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? PeakQueryDurationSort { get; init; }
        /// <summary>The number <see cref="BackendAge"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public long? BackendAgeSort { get; init; }
        /// <summary>The number <see cref="HorizonHoldShare"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? HorizonHoldShareSort { get; init; }
        /// <summary>The number <see cref="IdleInTransactionShare"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash or is blank.</summary>
        public double? IdleInTransactionShareSort { get; init; }
    }

    /// <summary>
    /// Projects one session-state row. <c>PeakHorizonAge</c> of <c>-1</c> here was MEASURED (the session pinned
    /// nothing), so it renders as words, not the dash. The three flags are re-derived for the XAML triggers and tests
    /// pin them to the MCP band.
    /// </summary>
    internal static SessionStateRow SessionState(DarlingPgSessionStatesReader.PgSessionStateRow r)
    {
        /* Redaction is asked FIRST and suppresses both other flags, for the same reason the read's finding
           does: with the state columns NULL, the inputs to every judgement below are missing, and a flag
           derived from them would report an absent GRANT as an observation about the workload. */
        var unknown = r.StateWasRedacted;

        var sustained = !unknown && DarlingPgSessionStatesReader.IsSustainedHolder(r);

        /* Deliberately NOT gated on PeakHorizonAge < 0, and the gate that used to be here was a real
           cross-surface bug. is_horizon_holder means "the OLDEST holder on the instance", not "holds
           anything" - so on a busy instance several genuinely long idle transactions each take turns
           being oldest, none of them clears the sustained threshold, and every one of them pinned
           something. Requiring "pinned nothing" here painted all of them Healthy while the MCP band
           called them Warning. The band is "long idle transaction", full stop; whether it pins is an
           orthogonal fact the horizon columns already carry. */
        var longIdleTransaction = !unknown
            && r.IdleInTransactionSamples > 0
            && r.PeakIdleInTransactionDurationMs >= IdleWithoutHorizonAttentionMs;

        var caveats = new List<string>();
        if (r.StateWasRedacted)
        {
            caveats.Add("state columns REDACTED: the monitoring login lacks pg_monitor here");
        }

        if (r.CaptureWasTruncated)
        {
            caveats.Add("a capture hit the per-capture row cap, so this is a worst-first sample of more");
        }

        /* wait_event_type and wait_event are two halves of one name ("Lock: transactionid") and are worth
           little apart: the type alone is a category, the event alone repeats across categories. */
        var wait = string.Join(": ", new[] { r.LastWaitEventType, r.LastWaitEvent }
            .Where(part => !string.IsNullOrWhiteSpace(part)));

        return new SessionStateRow
        {
            Pid = r.Pid,
            BackendId = r.BackendId,
            DatabaseName = r.DatabaseName ?? "",
            Username = r.Username ?? "",
            ApplicationName = r.ApplicationName ?? "",
            ClientAddr = r.ClientAddr ?? "",
            BackendType = r.BackendType ?? "",
            LastState = r.LastState ?? "",
            LastWait = wait,
            LastCommandTag = r.LastCommandTag ?? "",
            /* #7428: "no statement" for 0 and the dash for a null id, like every other PostgreSQL query id cell. */
            LastQueryId = r.LastQueryId is { } queryId
                ? (queryId == 0 ? "no statement" : queryId.ToString("N0", CultureInfo.CurrentCulture))
                : "—",
            StatementText = r.LastQueryId is null or 0 ? "" : r.LastQueryText ?? "(statement text not captured yet)",
            PeakHorizonAge = r.PeakHorizonAge < 0
                ? PinsNothingText
                : CountText.Plural(r.PeakHorizonAge, "transaction"),
            /* These two keep the ordinary dash. They are the components of the horizon age above, and an
               absent one is the narrower statement "this session held no snapshot" / "no transaction id" —
               which the horizon column has already said in words. */
            PeakXminAge = Count(r.PeakXminAge),
            PeakXidAge = Count(r.PeakXidAge),
            /* PEAKS, not averages. The finding is how far this went, and averaging a hundred samples of a
               transaction that grew monotonically reports about half of what actually happened. */
            PeakXactDuration = Milliseconds(r.PeakXactDurationMs),
            PeakStateDuration = Milliseconds(r.PeakStateDurationMs),
            PeakQueryDuration = Milliseconds(r.PeakQueryDurationMs),
            BackendAge = Milliseconds(r.PeakBackendDurationMs),
            HorizonHoldShare = r.SampleCount <= 0
                ? NotApplicableText
                : string.Create(CultureInfo.CurrentCulture,
                    $"{r.HorizonHolderSamples:N0} of {r.SampleCount:N0} samples"),
            IdleInTransactionShare = r.SampleCount <= 0
                ? NotApplicableText
                : string.Create(CultureInfo.CurrentCulture,
                    $"{r.IdleInTransactionSamples:N0} of {r.SampleCount:N0} samples"),
            SampleCount = r.SampleCount,
            FirstSeenAt = Timestamp(r.FirstSeenAt),
            FirstSeenAtUtc = r.FirstSeenAt,
            LastSeenAt = Timestamp(r.LastSeenAt),
            LastSeenAtUtc = r.LastSeenAt,
            InstanceContext = string.Create(CultureInfo.CurrentCulture,
                $"{r.IdleInTransactionSessions:N0} idle in xact / {r.ActiveSessions:N0} active / "
                + $"{r.TotalSessions:N0} sessions; {r.ReportableSessions:N0} reportable"),
            Caveats = string.Join("; ", caveats),
            IsSustainedHorizonHolder = sustained,
            IsLongIdleTransaction = longIdleTransaction,
            StateUnknown = unknown,
            LastQueryIdSort = r.LastQueryId,
            PeakHorizonAgeSort = Raw(r.PeakHorizonAge),
            PeakXminAgeSort = Raw(r.PeakXminAge),
            PeakXidAgeSort = Raw(r.PeakXidAge),
            PeakXactDurationSort = Raw(r.PeakXactDurationMs),
            PeakStateDurationSort = Raw(r.PeakStateDurationMs),
            PeakQueryDurationSort = Raw(r.PeakQueryDurationMs),
            BackendAgeSort = Raw(r.PeakBackendDurationMs),
            HorizonHoldShareSort = r.SampleCount <= 0 ? null : r.HorizonHolderSamples / (double)r.SampleCount,
            IdleInTransactionShareSort = r.SampleCount <= 0 ? null : r.IdleInTransactionSamples / (double)r.SampleCount,
        };
    }

    /// <summary>One write-side metric, as a display row.</summary>
    internal sealed class WriteStatRow
    {
        public string Group { get; init; } = "";
        public string Metric { get; init; } = "";

        /// <summary>The change across the window, or an em dash when the value is NULL. The dash is
        /// deliberate and is NOT rendered as 0 — a metric can be null because this PostgreSQL major does not
        /// expose it, or because its statistics family was reset inside the window, and both of those are
        /// "we do not know" rather than "nothing happened".</summary>
        public string Value { get; init; } = "";
        /// <summary>The number <see cref="Value"/> is formatted from (#6104); null where the cell shows the dash.
        /// The metrics are counts, milliseconds and bytes in one column, so this orders within one kind of
        /// metric and across kinds by magnitude only.</summary>
        public double? ValueSort { get; init; }

        public string Note { get; init; } = "";
    }

    /// <summary>
    /// The write stats caption when nothing was reset (#12169). Aurora's checkpointer ticks on a clock, so it gets its
    /// own note. Unknown engine reads as stock. <paramref name="fullPageImagesBlank"/> drops that sentence (#12469).
    /// </summary>
    internal static string WriteStatsCaption(string? engineKind, bool fullPageImagesBlank = false) =>
        "Change across the window, not the counters' cumulative levels. "
        + (MonitoredEngineKind.IsAurora(engineKind)
            ? PgWriteStatsText.AuroraCheckpointNote
              + " A blank value is a metric this server does not expose, which is not zero: Aurora does not implement pg_stat_wal, so every WAL figure is blank."
            : "Requested checkpoints climbing against timed ones is the max_wal_size-too-small signal"
              + (fullPageImagesBlank ? "." : "; full-page images spiking right after each checkpoint points at checkpoint_timeout instead.")
              + " A blank value is a metric this PostgreSQL version does not expose, which is not zero.");

    /// <summary>
    /// The caption when a statistics family was reset inside the window (#12169). An Aurora server's caption keeps the checkpoint note after the
    /// reset text, so the panel still says what the checkpoint figures mean.
    /// </summary>
    internal static string WriteStatsResetCaption(string? engineKind) =>
        "At least one statistics family was RESET inside this window, so its counters went "
        + "backwards. Those metrics are left blank rather than differenced across the reset: a "
        + "difference taken across one reports an enormous number that looks like a catastrophe "
        + "and means nothing. The families reset independently, so the untouched ones below are "
        + "still accurate."
        + (MonitoredEngineKind.IsAurora(engineKind) ? " " + PgWriteStatsText.AuroraCheckpointNote : string.Empty);

    /// <summary>
    /// The caption's sentence for a restart inside the window (#3955, #12169). On stock PostgreSQL the shutdown checkpoint lands in the
    /// checkpoint counters. An Aurora server's checkpoint figures are no write signal, so its sentence gives only the restart and the blank figures.
    /// </summary>
    internal static string WriteStatsRestartCaption(string? engineKind) =>
        MonitoredEngineKind.IsAurora(engineKind)
            ? "PostgreSQL RESTARTED inside this window: a checkpoint figure is not stated across a restart, so the checkpoint Requested, Write "
              + "Time, Sync Time and buffer figures are left blank."
            : "PostgreSQL RESTARTED inside this window: the shutdown checkpoint is counted as requested and its "
              + "own write, sync and buffer work lands in the same counters, so the checkpoint Requested, Write "
              + "Time, Sync Time and buffer figures are left blank rather than read as the workload's.";

    /// <summary>The write stats panel's visible line; <see cref="WriteStatsNote"/> is its tooltip.</summary>
    internal static string WriteStatsShortNote(DarlingPgWriteStatsReader.PgWriteStatsRow row, string? engineKind)
    {
        if (row.ResetDuringWindow)
        {
            return "Counters were reset in this window, so the affected figures are blank.";
        }

        if (row.PostmasterRestartedDuringWindow)
        {
            return "PostgreSQL restarted in this window, so checkpoint details are blank.";
        }

        return MonitoredEngineKind.IsAurora(engineKind)
            ? "Change across the window. On Aurora, checkpoint counts are not a write signal."
            : "Change across the window. A blank value is not exposed by this server, so it is not zero.";
    }

    /// <summary>
    /// The write stats panel's note for a row: the reset caption when a family was reset, else the stock or Aurora caption, which leaves out its
    /// full-page images sentence when the row's Full Page Images value is blank (#12469). A restart inside the window adds its own sentence (#3955).
    /// </summary>
    internal static string WriteStatsNote(DarlingPgWriteStatsReader.PgWriteStatsRow row, string? engineKind) =>
        (row.ResetDuringWindow ? WriteStatsResetCaption(engineKind) : WriteStatsCaption(engineKind, row.WalFpi is null))
        + (row.PostmasterRestartedDuringWindow ? " " + WriteStatsRestartCaption(engineKind) : string.Empty);

    /// <summary>What a blank WAL row means on Aurora (#12169): the engine has no pg_stat_wal, whatever the PostgreSQL major.</summary>
    private const string AuroraWalBlankNote = "Blank on Aurora, which does not implement pg_stat_wal.";

    /// <summary>The Sync Time row's note (#12169): the storage reading on stock PostgreSQL, no write or storage claim on Aurora.</summary>
    internal static string WriteStatsSyncTimeNote(string? engineKind) =>
        "Time spent in fsync during checkpoints. "
        + (MonitoredEngineKind.IsAurora(engineKind)
            ? "On Aurora this time is not a write or storage signal."
            : "High here with low write time points at the storage rather than at the volume.");

    /// <summary>The Timed checkpoints row's note (#12169): the healthy kind on stock PostgreSQL, no write claim on Aurora.</summary>
    internal static string WriteStatsTimedNote(string? engineKind) =>
        MonitoredEngineKind.IsAurora(engineKind)
            ? "On Aurora this count ticks on a clock whatever the load, so it is not a write signal."
            : "Checkpoints that began because checkpoint_timeout elapsed. This is the healthy kind.";

    /// <summary>The Requested checkpoints row's note (#12169): the max_wal_size signal on stock PostgreSQL, no write claim on Aurora.</summary>
    internal static string WriteStatsRequestedNote(string? engineKind) =>
        MonitoredEngineKind.IsAurora(engineKind)
            ? "On Aurora this count ticks on a clock too, so its share against Timed is not a write signal."
            : "Began because WAL volume demanded one. Climbing against Timed is the classic max_wal_size-too-small signal.";

    /// <summary>
    /// One display row per write-side metric (#2544), in causal order. A NULL metric is kept with its reason: PostgreSQL
    /// 17 moved buffers_backend to <c>pg_stat_io</c>, and 18 removed the WAL timing columns.
    /// </summary>
    internal static List<WriteStatRow> WriteStatsRows(DarlingPgWriteStatsReader.PgWriteStatsRow row, string? engineKind = null, int? postgresMajor = null)
    {
        ArgumentNullException.ThrowIfNull(row);

        var isAurora = MonitoredEngineKind.IsAurora(engineKind);
        /* #12451: a stock server below 14 has no pg_stat_wal, so a blank WAL row names the major, by the rule the MCP reply uses. Aurora keeps its own reason. */
        var walBelowView = !isAurora && PgWriteStatsText.WalAbsentBelowView(postgresMajor, row.WalRecords is not null || row.WalBytes is not null);
        var walBlank = isAurora ? AuroraWalBlankNote : walBelowView ? "Blank: " + PgWriteStatsText.WalBelowViewClause(postgresMajor) + "." : string.Empty;
        string WalNote(string note) => walBlank.Length > 0 ? note + " " + walBlank : note;
        string WalBlankOr(string note) => walBlank.Length > 0 ? walBlank : note;

        /* #3955: the five checkpoint figures a shutdown checkpoint lands in are blank across a restart, for a reason
           neither the version notes nor the reset note cover, so each of those rows says it in its own note.
           #12169: an Aurora server's figures are no write signal, so its note gives the restart first and then the row's own note. */
        string Checkpoint(string note) => row.PostmasterRestartedDuringWindow
            ? (isAurora
                ? "Blank: PostgreSQL restarted inside this window. " + note
                : "Blank: PostgreSQL restarted inside this window. The shutdown checkpoint skews this figure.")
            : note;

        return new List<WriteStatRow>
        {
            Metric("Checkpoints", "Timed", row.CheckpointsTimed, WriteStatsTimedNote(engineKind)),
            Metric("Checkpoints", "Requested", row.CheckpointsRequested, Checkpoint(WriteStatsRequestedNote(engineKind))),
            Metric("Checkpoints", "Completed", row.CheckpointsDone,
                "PostgreSQL 18+. Blank on earlier majors, which do not expose it."),
            MetricMs("Checkpoints", "Write Time (ms)", row.CheckpointWriteTimeMs,
                Checkpoint("Time spent writing buffers during checkpoints.")),
            MetricMs("Checkpoints", "Sync Time (ms)", row.CheckpointSyncTimeMs,
                Checkpoint(WriteStatsSyncTimeNote(engineKind))),
            Metric("Checkpoints", "Buffers Written", row.BuffersWrittenCheckpoint,
                Checkpoint("Buffers written by the checkpointer.")),
            /* Two reasons can blank this one, so the restart note names both rather than replacing the version note. */
            Metric("Checkpoints", "SLRU Written", row.SlruWritten,
                row.PostmasterRestartedDuringWindow
                    ? "PostgreSQL 18+. Blank on earlier majors, and across a restart inside this window."
                    : "PostgreSQL 18+. Blank on earlier majors."),
            Metric("Restartpoints", "Timed", row.RestartpointsTimed,
                "A standby's equivalent of a checkpoint. PostgreSQL 17+, and zero on a primary."),
            Metric("Restartpoints", "Requested", row.RestartpointsRequested,
                "PostgreSQL 17+, and zero on a primary."),
            Metric("Restartpoints", "Completed", row.RestartpointsDone,
                "PostgreSQL 17+. Requested rising without Completed means replay is falling behind."),
            Metric("Background Writer", "Buffers Cleaned", row.BuffersClean,
                "Buffers the background writer wrote out ahead of demand."),
            Metric("Background Writer", "Hit Max Written", row.MaxwrittenClean,
                "Rounds stopped early at bgwriter_lru_maxpages. A steady non-zero means the writer is capped."),
            Metric("Background Writer", "Buffers Allocated", row.BuffersAlloc,
                "Buffers handed out: the denominator for how hard the pool is being churned."),
            Metric("Background Writer", "Buffers Written By Backends", row.BuffersBackend,
                "Queries writing their own buffers. Blank on PostgreSQL 17+, see the grid above."),
            Metric("Background Writer", "Backend fsyncs", row.BuffersBackendFsync,
                "Blank on PostgreSQL 17+ for the same reason."),
            /* #12169: Aurora has no pg_stat_wal, so every WAL row is blank there and says why. The full-page images row also drops its checkpoint_timeout reading. */
            Metric("WAL", "Records", row.WalRecords, WalNote("WAL records generated.")),
            /* #12451: the checkpoint_timeout reading is a claim about a value, so a blank value carries none. */
            Metric("WAL", "Full Page Images", row.WalFpi,
                isAurora || row.WalFpi is null
                    ? WalNote("Full-page writes.")
                    : "Full-page writes. A spike after each checkpoint suggests checkpoint_timeout is too low."),
            MetricBytes("WAL", "Bytes", row.WalBytes, WalNote("WAL volume generated across the window.")),
            Metric("WAL", "Buffers Full", row.WalBuffersFull, WalNote("Times a backend had to flush WAL because wal_buffers was full.")),
            Metric("WAL", "Writes", row.WalWrite,
                WalBlankOr("Blank on PostgreSQL 18+, which removed the WAL write/sync counters.")),
            Metric("WAL", "Syncs", row.WalSync, WalBlankOr("Blank on PostgreSQL 18+.")),
            MetricMs("WAL", "Write Time (ms)", row.WalWriteTimeMs, WalBlankOr("Blank on PostgreSQL 18+.")),
            MetricMs("WAL", "Sync Time (ms)", row.WalSyncTimeMs, WalBlankOr("Blank on PostgreSQL 18+.")),
        };

        /* Three overloads rather than one taking a formatted string, so a caller cannot accidentally pass
           "0" where the value was null. The em dash is produced HERE, once, from an actual null. */
        static WriteStatRow Metric(string group, string metric, long? value, string note) =>
            Row(group, metric, value?.ToString("N0", CultureInfo.CurrentCulture), value, note);

        static WriteStatRow MetricMs(string group, string metric, double? value, string note) =>
            Row(group, metric, value?.ToString("N1", CultureInfo.CurrentCulture), value, note);

        static WriteStatRow MetricBytes(string group, string metric, decimal? value, string note) =>
            Row(group, metric, value is { } v ? Bytes((long)v) : null, (double?)value,
                value is { } raw ? string.Create(CultureInfo.CurrentCulture, $"{note} {raw:N0} bytes.") : note);

        static WriteStatRow Row(string group, string metric, string? formatted, double? sortValue, string note) => new()
        {
            Group = group,
            Metric = metric,
            /* EM DASH, never "0". A null here means either that this PostgreSQL major does not expose the
               counter or that its statistics family was reset inside the window - both "unknown", and both
               the opposite of "nothing happened". */
            Value = formatted ?? "\u2014",
            ValueSort = sortValue,
            Note = note,
        };
    }

    /// <summary>One SLRU cache (#13379).</summary>
    internal sealed class SlruRow
    {
        public string Name { get; init; } = "";
        public long BlksHit { get; init; }
        public long BlksRead { get; init; }
        /// <summary>The share, or words when the cache saw too few blocks for the share to mean anything.</summary>
        public string ReadPct { get; init; } = "";
        public double? ReadPctSort { get; init; }
        public long BlksZeroed { get; init; }
        public long BlksWritten { get; init; }
        public long Flushes { get; init; }
        public long Truncates { get; init; }
    }

    /// <summary>The grid's rows. Only <c>ok</c> has any, so zeros never stand in for a missing sample.</summary>
    internal static List<SlruRow> SlruRows(string status, IReadOnlyList<DarlingPgWriteStatsReader.PgSlruRow> rows) =>
        status != "ok" ? [] : rows.Select(r =>
        {
            var judged = r.BlksHit + r.BlksRead >= PgTargetScorer.SlruMinimumBlocks ? r.ReadPct : null;
            return new SlruRow
            {
                Name = r.Name,
                BlksHit = r.BlksHit,
                BlksRead = r.BlksRead,
                ReadPct = judged is { } share ? share.ToString("N1", CultureInfo.CurrentCulture) : r.ReadPct is null ? "--" : "too few to judge",
                ReadPctSort = judged,
                BlksZeroed = r.BlksZeroed,
                BlksWritten = r.BlksWritten,
                Flushes = r.Flushes,
                Truncates = r.Truncates,
            };
        }).ToList();

    /// <summary>The SLRU panel's line and its tooltip. Both are empty when nothing qualifies the rows.</summary>
    internal static (string Short, string? Full) SlruNote(
        string status, IReadOnlyList<DarlingPgWriteStatsReader.PgSlruRow> rows, string? engineKind, int? postgresMajor, Func<DateTime, string> time)
    {
        var isAurora = MonitoredEngineKind.IsAurora(engineKind);
        var line = PgSlruText.EmptyLine(status) ?? PgSlruText.RowsLine(isAurora, rows.Any(r => r.ResetDuringWindow || r.LeftOut));
        if (line is null)
        {
            return (string.Empty, null);
        }

        var observedFrom = status == "no_change" ? DarlingPgWriteStatsReader.SlruObservedFrom(rows) : null;
        var full = PgSlruText.PanelDetail(
            PgSlruText.Note(status, postgresMajor, observedFrom is not null, rows.Any(r => r.LeftOut)), status, observedFrom is { } at ? time(at) : null);
        return (line, isAurora ? full + " " + PgSlruText.AuroraEngineNote : full);
    }

    // -- Locks, sampled waits, replication, column statistics, index bloat: the time columns (#4766) ---------

    /* These five grids used to bind the shared reader's row as it came, so each of their time columns was a
       DateTime: it printed the raw UTC value in every display mode, where every other time on the tab follows
       the mode and words the offset of a repeated autumn hour. The reader rows are shared with the MCP tools and
       stay as they are; each grid now binds one of the display rows below.

       A display row keeps the reader row's property names and types for every column the grid binds, so the other
       bindings and the sort keys of the other columns are unchanged. The time is the one exception: it becomes text
       under its old name (PgDisplay.Timestamp), with the instant it was formatted from beside it as <Name>Utc,
       which is what the column sorts by.

       The reader's value IS a UTC instant. The store keeps these columns as timestamp (no zone), the collectors
       write UTC into them (the replication collector converts the standby's backend_start with AT TIME ZONE 'UTC'
       first), and each reader stamps the value Kind=Utc as it reads it. */

    /// <summary>One lock group of the Locks grid: the reader's columns, with Last Seen as text.</summary>
    internal sealed class LockStatRow
    {
        public string? DatabaseName { get; init; }
        public string? LockType { get; init; }
        public string? Mode { get; init; }
        public bool Granted { get; init; }
        public string GrantedText => Granted ? "Yes" : "No";
        public long? RelationOid { get; init; }
        public string? RelationName { get; init; }
        public long Captures { get; init; }
        public long TotalCaptures { get; init; }
        public long MaxBackends { get; init; }
        public double? MaxWaitMs { get; init; }
        public string LastSeen { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastSeen"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime LastSeenUtc { get; init; }
    }

    internal static List<LockStatRow> LockStatRows(IReadOnlyList<DarlingPgLockStatsReader.PgLockStatRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(LockStat).ToList();
    }

    internal static LockStatRow LockStat(DarlingPgLockStatsReader.PgLockStatRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        LockType = row.LockType,
        Mode = row.Mode,
        Granted = row.Granted,
        RelationOid = row.RelationOid,
        RelationName = row.RelationName,
        Captures = row.Captures,
        TotalCaptures = row.TotalCaptures,
        MaxBackends = row.MaxBackends,
        /* #6225: a measured double carries its float noise; every other ms column is rounded to one place. */
        MaxWaitMs = row.MaxWaitMs is { } maxWait ? Math.Round(maxWait, 1) : null,
        LastSeen = Timestamp(row.LastSeen),
        LastSeenUtc = row.LastSeen,
    };

    // -- Instance events and CloudWatch signals of an Aurora or RDS instance (#12056) --------------------------

    /// <summary>One control-plane event of the Instance Events grid: the reader's columns, with When as text.</summary>
    internal sealed class InstanceEventRow
    {
        public string EventTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="EventTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime EventTimeUtc { get; init; }
        public string EventKind { get; init; } = "";
        public string SourceType { get; init; } = "";
        public string SourceId { get; init; } = "";
        public string Categories { get; init; } = "";
        public string Message { get; init; } = "";
    }

    /// <summary>A cloud event kind or category list in words: "low_storage" reads "Low storage".</summary>
    internal static string EventWords(string? text)
    {
        var words = (text ?? "").Replace('_', ' ').Trim();
        return words.Length == 0 ? "" : char.ToUpperInvariant(words[0]) + words[1..];
    }

    internal static List<InstanceEventRow> InstanceEventRows(IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceEventRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(r => new InstanceEventRow
        {
            EventTime = Timestamp(r.EventTimeUtc),
            EventTimeUtc = r.EventTimeUtc,
            EventKind = EventWords(r.EventKind),
            SourceType = r.SourceType,
            SourceId = r.SourceId,
            Categories = EventWords(r.Categories),
            Message = r.Message,
        }).ToList();
    }

    /// <summary>One CloudWatch signal of the Instance Signals grid: the newest datapoint of one metric, with its own time and age.</summary>
    internal sealed class InstanceSignalRow
    {
        public string SourceId { get; init; } = "";
        public string MetricName { get; init; } = "";
        public double Value { get; init; }
        public string Unit { get; init; } = "";
        private bool IsBytes => string.Equals(Unit, "bytes", StringComparison.OrdinalIgnoreCase);
        private bool IsByteRate => string.Equals(Unit, "bytes_per_second", StringComparison.OrdinalIgnoreCase);
        private bool IsMilliseconds => string.Equals(Unit, "milliseconds", StringComparison.OrdinalIgnoreCase);
        private bool IsMicroseconds => string.Equals(Unit, "microseconds", StringComparison.OrdinalIgnoreCase);
        /// <summary><see cref="Value"/> as the grid draws it: a readable size, rate or time, two decimals for the rest. The column sorts by the number.</summary>
        public string ValueText => IsBytes ? Bytes((long)Value)
            : IsByteRate ? Bytes((long)Value) + "/s"
            : IsMicroseconds ? Microseconds(Value)
            : IsMilliseconds ? Microseconds(Value * 1000)
            : Value.ToString(IsWholeCount ? "N0" : "N2", CultureInfo.CurrentCulture);
        /// <summary>A count is whole, but a small average (a queue depth of 0.4) keeps its decimals.</summary>
        private bool IsWholeCount => string.Equals(Unit, "count", StringComparison.OrdinalIgnoreCase) && (Value == Math.Floor(Value) || Math.Abs(Value) >= 10);
        /// <summary>Blank when <see cref="ValueText"/> carries its own unit.</summary>
        public string UnitText => IsBytes || IsByteRate || IsMicroseconds || IsMilliseconds ? "" : IsPerSecond ? "per second" : Unit;
        /// <summary>#13303: every IOPS figure is a rate, except Aurora's volume counts, which are totals of five minutes.</summary>
        private bool IsPerSecond => string.Equals(Unit, "count", StringComparison.OrdinalIgnoreCase)
            && MetricName.EndsWith("IOPS", StringComparison.OrdinalIgnoreCase) && !MetricName.StartsWith("Volume", StringComparison.Ordinal);
        public string MetricTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="MetricTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime MetricTimeUtc { get; init; }
        /// <summary>
        /// Whole minutes between the datapoint and the end of the window. Each metric has its own age on purpose: a signal the exporter
        /// stopped publishing keeps its last datapoint, and the grid must not pass it off as current beside its fresher neighbours.
        /// </summary>
        public int AgeMinutes { get; init; }
    }

    /// <summary>One row of the Instance Cluster grid (#12056): a member with its role and parameter group status, or one queued maintenance action.</summary>
    internal sealed class InstanceClusterRow
    {
        public string Kind { get; init; } = "";
        public string Name { get; init; } = "";
        public string Status { get; init; } = "";
        public string Detail { get; init; } = "";
    }

    /// <summary>The members first, then the maintenance actions, each in the reader's order. A value that the provider did not give prints as blank.</summary>
    internal static List<InstanceClusterRow> InstanceClusterRows(DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        var rows = snapshot.Members.Select(m => new InstanceClusterRow
        {
            Kind = "Member",
            Name = m.MemberId,
            Status = m.Role,
            Detail = (m.State is { Length: > 0 } state ? "State: " + state + ". " : "")
                + (m.InstanceClass is { Length: > 0 } size ? "Size: " + size + ". " : "")
                + (m.Availability is { Length: > 0 } availability ? "Availability: " + availability + ". " : "")
                + (m.StorageType is { Length: > 0 } storage ? "Storage: " + storage + ". " : "")
                + (m.ParameterGroupStatus is { Length: > 0 } status ? "Parameter group: " + status + ". " : "")
                + (m.ObservedUtc is { } observed ? "Read at " + Timestamp(observed) + "." : ""),
        }).ToList();

        rows.AddRange(snapshot.Maintenance.Select(a => new InstanceClusterRow
        {
            Kind = "Maintenance",
            Name = a.Action,
            Status = a.OptInStatus ?? "",
            Detail = (a.CurrentApplyDateUtc is null && a.AutoAppliedAfterDateUtc is null ? a.Description : WithFullStop(a.Description))
                + (a.CurrentApplyDateUtc is { } apply ? " Applies " + Timestamp(apply) + "." : "")
                + (a.AutoAppliedAfterDateUtc is { } after ? " Applied automatically after " + Timestamp(after) + "." : ""),
        }));

        return rows;
    }

    /// <summary>The signals as the grid draws them, one row per source and metric in name order, each with its own age.</summary>
    internal static List<InstanceSignalRow> InstanceSignalRows(
        IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow> rows, DateTime windowEndUtc)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows
            .OrderBy(r => r.SourceId, StringComparer.Ordinal)
            .ThenBy(r => r.MetricName, StringComparer.Ordinal)
            .Select(r => new InstanceSignalRow
            {
                SourceId = r.SourceId,
                MetricName = r.MetricName,
                Value = r.Value,
                Unit = r.Unit,
                MetricTime = Timestamp(r.MetricTimeUtc),
                MetricTimeUtc = r.MetricTimeUtc,
                AgeMinutes = (int)Math.Max(0, (windowEndUtc - r.MetricTimeUtc).TotalMinutes),
            }).ToList();
    }

    /// <summary>One sampled wait of the Wait Sampling grid: the reader's columns, with Last Seen as text.</summary>
    internal sealed class WaitSamplingRow
    {
        public string? EventType { get; init; }
        public string? Event { get; init; }
        /// <summary>Null is a target that does not report a query id (#6836): the grid shows the not-applicable dash, never 0.</summary>
        public long? QueryId { get; init; }
        /// <summary>#7428: what the Query ID cell shows: "no statement" for 0, the dash for null, else the id. The column sorts by <see cref="QueryId"/>, the number.</summary>
        public string QueryIdText { get; init; } = "";
        /// <summary>#7428: the captured statement text for the Statement column, or "(statement text not captured yet)" until the hourly capture reaches the id. Empty for 0 and for a null id, which name no statement. Derived, so it is not the reader's QueryText column.</summary>
        public string StatementText { get; init; } = "";
        public long SampleCount { get; init; }
        public long EstimatedWaitMs { get; init; }
        public int BackendCount { get; init; }
        public bool CounterReset { get; init; }
        public string CounterResetText => CounterReset ? "Yes" : "No";
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
    }

    /// <summary>#7428: the Query ID cell of a PostgreSQL grid. 0 is work belonging to no statement and reads "no statement", a bare 0 beside a real
    /// 19-digit id would read as an id. Null is a target that does not report an id and reads as the dash. The number stays on the row for sorting.</summary>
    internal static string QueryIdText(long? queryId) =>
        queryId is null ? "—" : queryId == 0 ? "no statement" : queryId.Value.ToString(System.Globalization.CultureInfo.InvariantCulture);

    internal static List<WaitSamplingRow> WaitSamplingRows(IReadOnlyList<DarlingPgWaitSamplingReader.PgWaitSamplingRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(WaitSampling).ToList();
    }

    internal static WaitSamplingRow WaitSampling(DarlingPgWaitSamplingReader.PgWaitSamplingRow row) => new()
    {
        EventType = row.EventType,
        Event = row.Event,
        QueryId = row.QueryId,
        QueryIdText = QueryIdText(row.QueryId),
        StatementText = row.QueryId is null or 0 ? "" : row.QueryText ?? "(statement text not captured yet)",
        SampleCount = row.SampleCount,
        EstimatedWaitMs = row.EstimatedWaitMs,
        BackendCount = row.BackendCount,
        CounterReset = row.CounterReset,
        CaptureTime = Timestamp(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
    };

    /// <summary>The lead of the predicate statistics note: the predicate count and the sample rate the rows were taken at.</summary>
    internal static string PredicateStatsSummary(int predicates, double sampled) =>
        string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(predicates, "predicate")}, sampled at {sampled * 100:N2}% of executions");

    /// <summary>How many wait rows are attributed to a statement. A null query id is a target that does not report
    /// one (#6836) and 0 is work belonging to no statement, so neither counts: a lifted <c>null != 0</c> is true
    /// and would call every row of a PostgreSQL 13 target attributed (#6849).</summary>
    internal static int WaitSamplingAttributedCount(IReadOnlyList<DarlingPgWaitSamplingReader.PgWaitSamplingRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Count(r => r.QueryId is not null and not 0);
    }

    /// <summary>The note over the Wait Sampling grid. The service tier appends
    /// <see cref="PgWaitInstrument.ServiceSampledCaveat"/>, the one copy the MCP read and the empty-state message
    /// also use, so the three surfaces cannot drift on what the caveat is (#6849). <paramref name="cadence"/> is the
    /// collector's cadence phrase.</summary>
    internal static string WaitSamplingSummary(IReadOnlyList<DarlingPgWaitSamplingReader.PgWaitSamplingRow> rows, bool serviceTier,
        bool instrumentKnown, string cadence, bool reset)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(rows.Count, "wait event")}, {WaitSamplingAttributedCount(rows):N0} attributed to a query")
            + (reset ? ", and rows with a counter reset in this window (a restart or pg_wait_sampling_reset_profile) cover only the time since the reset. " : ". ")
            + (serviceTier
                ? $"Instrument: SERVICE SAMPLER, the service polling pg_stat_activity {cadence}. "
                  + PgWaitInstrument.ServiceSampledCaveat + " "
                  + PgWaitInstrument.ServiceBackendsMeaning + " "
                : instrumentKnown
                    ? "Instrument: pg_wait_sampling extension (10 ms in-engine profiler). "
                      + PgWaitInstrument.ExtensionBackendsMeaning + " "
                    : string.Empty)
            + "Est. Wait is samples times the profile period, an estimate and not a measured duration. "
            + "Query ID 0 is a background process, and CPU/Running is on processor.";
    }

    /// <summary>
    /// #12333: one statement and wait of the Sampled Waits grid when Performance Insights answers, the web's <c>PG_WAIT_INSIGHTS_COLUMNS</c>. Calls and
    /// total exec are null (a blank cell) for a statement the statement stats did not hold in the window, and for a synthetic Performance Insights id, never 0.
    /// </summary>
    internal sealed class WaitInsightsRow
    {
        public string Statement { get; init; } = "";
        /// <summary>Null is a synthetic Performance Insights id with no engine query id: the Query ID cell shows the not-applicable dash.</summary>
        public long? QueryId { get; init; }
        public string QueryIdText { get; init; } = "";
        public string? EventType { get; init; }
        public string? Event { get; init; }
        public double SessionSeconds { get; init; }
        public double PctOfLoad { get; init; }
        public long? Calls { get; init; }
        public long? TotalExecMs { get; init; }
    }

    /// <summary>
    /// #12333: the Sampled Waits grid's answer. Exactly one of the two row lists is filled, because Performance Insights samples every second all the time and
    /// the sampler one second in thirty, so the two sources are never added.
    /// </summary>
    internal sealed record WaitSamplingGridView(
        bool FromInsights, List<WaitInsightsRow> InsightsRows, double InsightsTotalSessionSeconds, List<DarlingPgWaitSamplingReader.PgWaitSamplingRow> SamplerRows);

    /// <summary>
    /// #12333: whether Performance Insights answers the window, decided the way the web's <c>get_pg_wait_sampling</c> does: its page holds a row that is not
    /// the service's own (#12293). Any other window answers from the sampler.
    /// </summary>
    internal static bool WaitInsightsAnswers(DarlingPgWaitSamplingReader.PgWaitInsightsPage insights)
    {
        ArgumentNullException.ThrowIfNull(insights);

        return insights.Rows.Count > 0;
    }

    /// <summary>
    /// #12333: the rows the Sampled Waits grid draws. When Performance Insights answers, its rows only (the sampler's are dropped, never added), else the sampler's.
    /// % of Load is the row's share of the window's whole load (the page's total, which the row limit cannot shrink), 0 when the window has none.
    /// </summary>
    internal static WaitSamplingGridView WaitSamplingGridFor(
        DarlingPgWaitSamplingReader.PgWaitInsightsPage insights, IReadOnlyList<DarlingPgWaitSamplingReader.PgWaitSamplingRow> samplerRows)
    {
        ArgumentNullException.ThrowIfNull(insights);
        ArgumentNullException.ThrowIfNull(samplerRows);

        if (!WaitInsightsAnswers(insights))
        {
            return new WaitSamplingGridView(false, [], 0, samplerRows.ToList());
        }

        var total = insights.WindowTotalSessionSeconds;
        var rows = insights.Rows.Select(r => new WaitInsightsRow
        {
            Statement = r.SqlText ?? "",
            QueryId = r.QueryId,
            QueryIdText = QueryIdText(r.QueryId),
            EventType = r.EventType,
            Event = r.Event,
            SessionSeconds = r.SessionSeconds,
            PctOfLoad = total > 0 ? Math.Round(r.SessionSeconds / total * 100, 1) : 0,
            Calls = r.Calls,
            TotalExecMs = r.TotalExecMs,
        }).ToList();
        return new WaitSamplingGridView(true, rows, total, []);
    }

    /// <summary>#12333: the note over the Sampled Waits grid when it shows Performance Insights rows. It names the source and what its columns are, as the web's note does.</summary>
    internal static string WaitInsightsSummary(int rows, double windowTotalSessionSeconds) =>
        string.Create(CultureInfo.InvariantCulture, $"{CountText.Plural(rows, "statement wait")} from AWS Performance Insights, {windowTotalSessionSeconds:N1} session-seconds of load in the window. ")
        + "Performance Insights samples the instance's active sessions every second, so these rows replace the wait sampler's for this window and are never added to them. "
        + "Session-Seconds is average active sessions times the seconds covered, summed over the window, and % of Load is of the window's whole load. "
        + "The statement is Performance Insights' tokenized text (literals removed). Query ID is the engine's statement id and joins the other grids, "
        + "with Calls and Total Exec from the statement stats of the same window. A synthetic Performance Insights id has none, and a statement the statement stats did not hold in the window shows none either.";

    /// <summary>One standby of the Replication grid: the reader's columns, with Connected Since as text.</summary>
    internal sealed class ReplicationStatRow
    {
        public string? ApplicationName { get; init; }
        public string? ClientAddr { get; init; }
        public string? State { get; init; }
        public string? SyncState { get; init; }
        public long? ReplayBytesBehind { get; init; }
        public long? WorstReplayBytesBehind { get; init; }
        public double? ReplayLagMs { get; init; }
        public double? WorstReplayLagMs { get; init; }
        public long Samples { get; init; }
        public long TotalSamples { get; init; }
        /// <summary>Empty when the collector recorded no start time for the standby.</summary>
        public string BackendStart { get; init; } = "";
        /// <summary>The UTC instant <see cref="BackendStart"/> is formatted from, or null when there is none. The column sorts by it, not by that text.</summary>
        public DateTime? BackendStartUtc { get; init; }
    }

    /// <summary>
    /// #8920: the sentence under an empty standby grid. Aurora readers read the shared storage volume and never
    /// appear in <c>pg_stat_replication</c>, so on an Aurora target an empty grid is the permanent answer and must
    /// not invite a search for a replication fault. Reader lag comes from CloudWatch, in the
    /// Instance Signals grid.
    /// </summary>
    internal static string ReplicationStatsEmptyNote(string? engineKind) => MonitoredEngineKind.IsAurora(engineKind)
        ? "No standby was streaming from this server in this window. Aurora readers use the shared storage "
          + "volume instead of streaming replication, so they never appear in pg_stat_replication and this "
          + "grid is always empty on an Aurora writer. That is not a replication fault. For a server added "
          + "by its cluster endpoint, each reader's lag, from CloudWatch, is in Instance Signals on the Activity tab."
        : "No standby was streaming from this server in this window. On a REPLICA that is the expected "
          + "answer: pg_stat_replication is the primary-side view and reports nothing unless this "
          + "server is cascading to a downstream of its own. On a primary it means nothing is "
          + "replicating from it, which is either correct or the finding.";

    internal static List<ReplicationStatRow> ReplicationStatRows(IReadOnlyList<DarlingPgReplicationStatsReader.PgReplicationStatRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(ReplicationStat).ToList();
    }

    internal static ReplicationStatRow ReplicationStat(DarlingPgReplicationStatsReader.PgReplicationStatRow row) => new()
    {
        ApplicationName = row.ApplicationName,
        ClientAddr = row.ClientAddr,
        State = row.State,
        SyncState = row.SyncState,
        ReplayBytesBehind = row.ReplayBytesBehind,
        WorstReplayBytesBehind = row.WorstReplayBytesBehind,
        ReplayLagMs = row.ReplayLagMs,
        WorstReplayLagMs = row.WorstReplayLagMs,
        Samples = row.Samples,
        TotalSamples = row.TotalSamples,
        BackendStart = Timestamp(row.BackendStart),
        BackendStartUtc = row.BackendStart,
    };

    /// <summary>One column of the Column Statistics grid: the reader's columns, with Captured as text.</summary>
    internal sealed class ColumnStatRow
    {
        public string? DatabaseName { get; init; }
        public string? SchemaName { get; init; }
        public string? TableName { get; init; }
        public string? ColumnName { get; init; }
        public double? NDistinct { get; init; }
        public double? NullFrac { get; init; }
        public int? AvgWidth { get; init; }
        public double? Correlation { get; init; }
        public double? TopValueFrequency { get; init; }
        public int? CommonValueCount { get; init; }
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
    }

    internal static List<ColumnStatRow> ColumnStatRows(IReadOnlyList<DarlingPgColumnStatsReader.PgColumnStatRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(ColumnStat).ToList();
    }

    internal static ColumnStatRow ColumnStat(DarlingPgColumnStatsReader.PgColumnStatRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        SchemaName = row.SchemaName,
        TableName = row.TableName,
        ColumnName = row.ColumnName,
        NDistinct = row.NDistinct,
        NullFrac = row.NullFrac,
        AvgWidth = row.AvgWidth,
        Correlation = row.Correlation,
        TopValueFrequency = row.TopValueFrequency,
        CommonValueCount = row.CommonValueCount,
        CaptureTime = SnapshotTime(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
    };

    /// <summary>One index of the Index Bloat grid: the reader's columns, with Measured and Estimated as text.</summary>
    internal sealed class IndexBloatRow
    {
        public string? DatabaseName { get; init; }
        public string? SchemaName { get; init; }
        public string? TableName { get; init; }
        public string? IndexName { get; init; }
        public string? MeasurementKind { get; init; }
        public long IndexBytes { get; init; }
        public long? EstimatedReclaimableBytes { get; init; }
        public double? EstBloatPct { get; init; }
        public double? AvgLeafDensity { get; init; }
        public double? LeafFragmentation { get; init; }
        public long? EmptyPages { get; init; }

        /// <summary>The reader row's own command for measuring this index exactly, taken as it is so the grid and the
        /// MCP payload cannot word it two ways.</summary>
        public string ExactMeasurementCommand { get; init; } = "";

        public string? SkippedReason { get; init; }

        /// <summary>When the index was exactly measured, as text; empty on a row with no exact measurement.</summary>
        public string MeasuredAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="MeasuredAt"/> is formatted from, or null. The column sorts by it, not by that text.</summary>
        public DateTime? MeasuredAtUtc { get; init; }

        /// <summary>When the index was estimated, as text; empty on a row that is not a successful estimate.</summary>
        public string EstimatedAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="EstimatedAt"/> is formatted from, or null. The column sorts by it, not by that text.</summary>
        public DateTime? EstimatedAtUtc { get; init; }
    }

    /// <summary>The first sentence above the grid, without its full stop. A skipped index is in none of its counts.</summary>
    internal static string IndexBloatSummary(IReadOnlyList<DarlingPgIndexBloatReader.PgIndexBloatRow> rows, long reclaimableBytes)
    {
        ArgumentNullException.ThrowIfNull(rows);

        var estimated = rows.Count(r => r.EstimatedAt is not null);
        var measured = rows.Count(r => r.MeasuredAt is not null);
        if (estimated + measured == 0)
        {
            return "No index shown has a bloat figure, see Skipped Reason";
        }

        var basis = (estimated, measured) switch
        {
            (_, 0) => $"{CountText.Plural(estimated, "index", "indexes")}, estimated from catalog statistics",
            (0, _) => $"{CountText.Plural(measured, "index", "indexes")}, from older exact measurements",
            _ => $"{CountText.Plural(estimated + measured, "index", "indexes")}, {estimated:N0} estimated from catalog statistics and {measured:N0} from older exact measurements",
        };
        return $"About {Bytes(reclaimableBytes)} looks reclaimable across {basis}";
    }

    internal static List<IndexBloatRow> IndexBloatRows(IReadOnlyList<DarlingPgIndexBloatReader.PgIndexBloatRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        return rows.Select(IndexBloat).ToList();
    }

    /* Which of the two times a row carries is the reader row's own rule (MeasuredAt and EstimatedAt there: exactly
       one is set on a row with an answer, neither on a row with a reason), so this reads them and does not restate it. */
    internal static IndexBloatRow IndexBloat(DarlingPgIndexBloatReader.PgIndexBloatRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        SchemaName = row.SchemaName,
        TableName = row.TableName,
        IndexName = row.IndexName,
        MeasurementKind = row.MeasurementKind,
        IndexBytes = row.IndexBytes,
        EstimatedReclaimableBytes = row.EstimatedReclaimableBytes,
        EstBloatPct = row.EstBloatPct,
        AvgLeafDensity = row.AvgLeafDensity,
        LeafFragmentation = row.LeafFragmentation,
        EmptyPages = row.EmptyPages,
        ExactMeasurementCommand = row.ExactMeasurementCommand,
        SkippedReason = row.SkippedReason,
        MeasuredAt = SnapshotTime(row.MeasuredAt),
        MeasuredAtUtc = row.MeasuredAt,
        EstimatedAt = SnapshotTime(row.EstimatedAt),
        EstimatedAtUtc = row.EstimatedAt,
    };

    /* #4966: the four latest-state grids whose reader rows carry the snapshot's own time. Each grid shows the newest
       row per key, so the rows' times can differ and the time is a column of its own. The reader row's time is naive
       UTC; the text is the display zone to the second, and the UTC instant beside it is what the column sorts by. */

    /// <summary>The snapshot time text every grid below shows: the display zone, to the second.</summary>
    internal static string SnapshotTime(DateTime? utc)
    {
        if (!utc.HasValue)
        {
            return string.Empty;
        }

        return ViewerTimeHelper.FormatForDisplay(utc.Value, "yyyy-MM-dd HH:mm:ss");
    }

    /// <summary>One extension of the Extensions grid, with the time of the snapshot that row came from.</summary>
    internal sealed class ExtensionRow
    {
        public string? DatabaseName { get; init; }
        public string ExtensionName { get; init; } = "";
        public string State { get; init; } = "";
        public string? InstalledVersion { get; init; }
        public string? DefaultVersion { get; init; }
        public string? Comment { get; init; }
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
    }

    internal static ExtensionRow Extension(DarlingPgExtensionAvailabilityReader.PgExtensionRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        ExtensionName = row.ExtensionName,
        State = row.State,
        InstalledVersion = row.InstalledVersion,
        DefaultVersion = row.DefaultVersion,
        Comment = row.Comment,
        CaptureTime = SnapshotTime(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
    };

    /// <summary>What a change of a setting needs, from its pg_settings context. The web's twin is <c>changeNeedsWord</c>.</summary>
    internal static string? ChangeNeeds(string? context) => context switch
    {
        "postmaster" => "restart",
        "backend" or "superuser-backend" => "reload, new connections",
        "internal" => "cannot be changed",
        "sighup" or "superuser" or "user" => "reload",
        _ => context,
    };

    /// <summary>A log event family in words: "Lock wait" from <c>lock_wait</c>. The web's twin is <c>logFamilyWord</c>.</summary>
    internal static string LogFamily(string? family) =>
        string.IsNullOrEmpty(family) ? "" : char.ToUpperInvariant(family[0]) + family[1..].Replace('_', ' ');

    /// <summary>One setting of the Server Config grid. Every row of one read carries the same snapshot time.</summary>
    internal sealed class ServerConfigRow
    {
        public string Name { get; init; } = "";
        public string? Setting { get; init; }
        public string? Unit { get; init; }
        public string? BootValue { get; init; }
        public string? Source { get; init; }
        public string? ChangeNeeds { get; init; }
        public string PendingRestart { get; init; } = "";
        public string? ShortDescription { get; init; }
        public string CollectionTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CollectionTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CollectionTimeUtc { get; init; }
    }

    internal static ServerConfigRow ServerConfig(DarlingPgServerConfigReader.PgConfigRow row) => new()
    {
        Name = row.Name,
        Setting = row.Setting,
        Unit = row.Unit,
        BootValue = row.BootValue,
        Source = row.Source,
        ChangeNeeds = ChangeNeeds(row.Context),
        PendingRestart = row.PendingRestart ? "Yes" : "No",
        ShortDescription = row.ShortDescription,
        CollectionTime = SnapshotTime(row.CollectionTimeUtc),
        CollectionTimeUtc = row.CollectionTimeUtc,
    };

    /// <summary>One change of the Configuration Changes grid (#6387): a parameter's old value beside its new one, at the
    /// snapshot that saw it. A server-wide change names no scope; a per-database or per-role override names the one it
    /// applies to, and says whether it was set, reset or changed.</summary>
    internal sealed class ConfigChangeRow
    {
        public string ChangedAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="ChangedAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime ChangedAtUtc { get; init; }
        public string Name { get; init; } = "";
        public string? OldValue { get; init; }
        public string? NewValue { get; init; }
        public string? Unit { get; init; }
        public string Scope { get; init; } = "";
        public string Kind { get; init; } = "";
        /// <summary>"resized by the platform" for a serverless target's platform-managed move (#9500), otherwise empty.</summary>
        public string Note { get; init; } = "";
        public string? ChangeNeeds { get; init; }
        public string? Source { get; init; }
        public string? ShortDescription { get; init; }
    }

    internal static ConfigChangeRow ConfigChange(DarlingPgServerConfigReader.PgConfigChangeRow row) => new()
    {
        ChangedAt = SnapshotTime(row.ChangedAtUtc),
        ChangedAtUtc = row.ChangedAtUtc,
        Name = row.Name,
        /* #7416 item 3: a pair that differs only in whitespace (log_line_prefix) shows it. */
        OldValue = ConfigValueText.Shown(row.OldValue, row.NewValue),
        NewValue = ConfigValueText.Shown(row.NewValue, row.OldValue),
        Unit = row.Unit,
        Scope = ConfigChangeScope(row),
        Kind = row.ChangeKind,
        Note = row.PlatformResized ? "resized by the platform" : "",
        ChangeNeeds = ChangeNeeds(row.Context),
        Source = row.Source,
        ShortDescription = row.ShortDescription,
    };

    /// <summary>"Server" for a server-wide change; otherwise the database and/or role an override is scoped to.</summary>
    internal static string ConfigChangeScope(DarlingPgServerConfigReader.PgConfigChangeRow row)
    {
        var parts = new List<string>();
        if (!string.IsNullOrEmpty(row.DatabaseName)) parts.Add("database " + row.DatabaseName);
        if (!string.IsNullOrEmpty(row.RoleName)) parts.Add("role " + row.RoleName);
        return parts.Count == 0 ? "Server" : string.Join(", ", parts);
    }

    /// <summary>One row of the Security grid (#12816). The words are the web page's.</summary>
    internal sealed class SecurityCheckRow
    {
        public string Check { get; init; } = "";
        public string State { get; init; } = "";
        public string Database { get; init; } = "";
        /// <summary>Null (an empty cell) when the check could not be read or does not apply.</summary>
        public long? Found { get; init; }
        public string Details { get; init; } = "";
        public HealthSeverity Severity { get; init; }
        public string Collected { get; init; } = "";
        public DateTime CollectedUtc { get; init; }
    }

    internal static SecurityCheckRow SecurityCheck(DarlingPgSecurityChecksReader.PgSecurityCheckRow row)
    {
        var read = row.State is not ("not_visible" or "not_applicable");
        var captured = DateTime.SpecifyKind(row.CapturedAt, DateTimeKind.Unspecified);
        return new SecurityCheckRow
        {
            Check = SecurityCheckName(row.CheckName),
            State = (row.State switch
            {
                "ok" => "OK",
                "review" => "Review",
                "warning" => "Warning",
                "not_visible" => "Not visible",
                "not_applicable" => "Does not apply",
                _ => row.State,
            }) + (row.IsOld ? " (old)" : ""),
            Database = row.DatabaseName ?? "",
            Found = read ? row.ItemCount : null,
            Details = SecurityDetails(row),
            Severity = row.State switch
            {
                "warning" or "review" => HealthSeverity.Warning,
                /* An old OK is no all-clear. */
                "ok" when !row.IsOld => HealthSeverity.Healthy,
                _ => HealthSeverity.Unknown,
            },
            Collected = SnapshotTime(captured),
            CollectedUtc = captured,
        };
    }

    private static string SecurityCheckName(string checkName) => checkName switch
    {
        "hba_no_password" => "No password rules",
        "hba_clear_password" => "Clear text password rules",
        "hba_md5" => "MD5 password rules",
        "hba_errors" => "pg_hba.conf errors",
        "password_encryption" => "Password storage",
        "unencrypted_sessions" => "Unencrypted sessions",
        "superuser_logins" => "Superuser logins",
        "server_access_logins" => "Server file access logins",
        "public_schema_create" => "Public schema CREATE",
        _ => checkName,
    };

    /// <summary>Warning and review: what it means, the first 3 items and how many more, then the fix (#13184). Else the stored reason, and for ok what it leaves open.</summary>
    internal static string SecurityDetails(DarlingPgSecurityChecksReader.PgSecurityCheckRow row)
    {
        if (row.State is "not_visible" or "not_applicable") return row.Reason ?? "";
        if (row.State is not ("warning" or "review")) return PgSecurityCheckText.WhenOk(row.CheckName);

        var shown = new List<string>();
        if (!string.IsNullOrEmpty(row.Items))
        {
            try
            {
                using var document = JsonDocument.Parse(row.Items);
                foreach (var item in document.RootElement.EnumerateArray().Take(3))
                {
                    shown.Add(SecurityItem(row.CheckName, item));
                }
            }
            catch (Exception ex) when (ex is JsonException or InvalidOperationException)
            {
                /* Items that cannot be read leave the meaning and the fix. */
                shown.Clear();
            }
        }

        var more = (row.ItemCount ?? 0) - shown.Count;
        var found = string.Join(", ", shown) + (more > 0 ? " and " + more.ToString(CultureInfo.InvariantCulture) + " more" : "");
        var fix = PgSecurityCheckText.HowToFix(row.CheckName);
        return string.Join(" ", new[]
        {
            PgSecurityCheckText.WhatItMeans(row.CheckName),
            shown.Count == 0 ? "" : "Found: " + found + ".",
            string.IsNullOrEmpty(fix) ? "" : "To fix: " + fix,
        }.Where(part => part.Length > 0));
    }

    private static string SecurityItem(string checkName, JsonElement item)
    {
        string Text(string name) =>
            !item.TryGetProperty(name, out var v) || v.ValueKind == JsonValueKind.Null ? ""
            : v.ValueKind == JsonValueKind.Array ? string.Join(",", v.EnumerateArray().Select(e => e.ToString()))
            : v.ToString();

        switch (checkName)
        {
            case "hba_errors": return "line " + Text("line");
            case "unencrypted_sessions": return Text("user") + " from " + Text("client_address") + " (" + Text("sessions") + ")";
            case "superuser_logins": return Text("role");
            case "server_access_logins": return Text("role") + " has " + Text("granted");
            default:
                var database = Text("database");
                var user = Text("user");
                var address = Text("address");
                return "line " + Text("line") + " " + Text("type") + " " + (database == user ? database : database + " " + user)
                    + (address.Length == 0 ? "" : " from " + address);
        }
    }

    /// <summary>One change of the Schema Changes grid (#12809).</summary>
    internal sealed class SchemaChangeRow
    {
        public string SeenAt { get; init; } = "";
        /// <summary>The UTC instant <see cref="SeenAt"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime SeenAtUtc { get; init; }
        public string Change { get; init; } = "";
        public string Object { get; init; } = "";
        public string Database { get; init; } = "";
        public string WhatChanged { get; init; } = "";
    }

    internal static SchemaChangeRow SchemaChange(DarlingPgSchemaChangesReader.PgSchemaChangeRow row)
    {
        var seen = DateTime.SpecifyKind(row.DetectedAt, DateTimeKind.Unspecified);
        return new SchemaChangeRow
        {
            SeenAt = SnapshotTime(seen),
            SeenAtUtc = seen,
            Change = SchemaChangeKind(row.ChangeKind),
            Object = SchemaChangeObject(row),
            Database = row.DatabaseName,
            WhatChanged = SchemaWhatChanged(row.PreviousName, row.Detail),
        };
    }

    internal static string SchemaChangeKind(string changeKind) => changeKind switch
    {
        "created" => "Created",
        "altered" => "Altered",
        "renamed" => "Renamed",
        "dropped" => "Dropped",
        "partitions_changed" => "Partitions changed",
        "size_jump" => "Size jump",
        "truncated_list" => "Not all listed",
        _ => changeKind,
    };

    /// <summary>The kind in words and the name, "on" the parent when there is one. A role or a database has no schema.</summary>
    internal static string SchemaChangeObject(DarlingPgSchemaChangesReader.PgSchemaChangeRow row)
    {
        if (row.ObjectName.Length == 0)
        {
            return string.Empty;
        }

        var name = row.SchemaName.Length == 0 ? row.ObjectName : row.SchemaName + "." + row.ObjectName;
        var text = row.ObjectKind.Replace('_', ' ') + " " + name;
        return string.IsNullOrEmpty(row.ParentName) ? text : text + " on " + row.ParentName;
    }

    /// <summary>One line from the change's <c>detail</c> JSON (#12809). A detail that does not parse gives an empty cell.</summary>
    internal static string SchemaWhatChanged(string? previousName, string? detail)
    {
        var parts = new List<string>();
        if (!string.IsNullOrEmpty(previousName)) parts.Add("was " + previousName);
        if (!string.IsNullOrEmpty(detail))
        {
            try
            {
                using var document = JsonDocument.Parse(detail);
                AddSchemaDetailParts(parts, document.RootElement);
            }
            catch (Exception ex) when (ex is JsonException or InvalidOperationException or FormatException)
            {
                return string.Empty;
            }
        }

        return string.Join(", ", parts);
    }

    private static void AddSchemaDetailParts(List<string> parts, JsonElement detail)
    {
        if (IsTrue(detail, "recreated")) parts.Add("dropped and created again");

        var added = Strings(detail, "columns_added");
        if (added.Count > 0) parts.Add("added " + string.Join(", ", added));
        var removed = Strings(detail, "columns_removed");
        if (removed.Count > 0) parts.Add("removed " + string.Join(", ", removed));

        foreach (var column in Items(detail, "columns_changed"))
        {
            var name = Value(column, "name");
            var field = Value(column, "field");
            parts.Add(field == "name"
                ? $"column {Value(column, "from")} renamed to {Value(column, "to")}"
                : $"{name} {FromTo(column, field)}");
        }

        foreach (var property in Items(detail, "properties_changed"))
        {
            parts.Add(FromTo(property, Value(property, "name").Replace('_', ' ')));
        }

        if (IsTrue(detail, "body_changed")) parts.Add("body changed");

        if (Number(detail, "indexes") is > 0 and var indexes) parts.Add(CountText.Plural(indexes, "index", "indexes"));
        if (Number(detail, "constraints") is > 0 and var constraints) parts.Add(CountText.Plural(constraints, "constraint"));
        if (Number(detail, "triggers") is > 0 and var triggers) parts.Add(CountText.Plural(triggers, "trigger"));

        var partitionsAdded = Number(detail, "partitions_added") ?? 0;
        var partitionsDropped = Number(detail, "partitions_dropped") ?? 0;
        /* The stored names are one list: the added partitions first, then the dropped ones, cut at a cap. */
        var names = Strings(detail, "partition_names");
        var addedNames = names.Take((int)Math.Min(partitionsAdded, names.Count)).ToList();
        if (partitionsAdded > 0) parts.Add(Partitions(partitionsAdded, "added", addedNames));
        if (partitionsDropped > 0) parts.Add(Partitions(partitionsDropped, "dropped", names.Skip(addedNames.Count).ToList()));

        if (Number(detail, "bytes_before") is { } before && Number(detail, "bytes_after") is { } after)
        {
            parts.Add($"{Bytes(before)} to {Bytes(after)}");
        }

        if (Number(detail, "not_listed") is > 0 and var notListed) parts.Add(CountText.Plural(notListed, "more change"));
    }

    /// <summary>A generated column's expression is stored as "it changed", with neither side, so there is no from and to to show.</summary>
    private static string FromTo(JsonElement item, string what)
    {
        var from = Value(item, "from");
        var to = Value(item, "to");
        return from == "none" && to == "none" ? what + " changed" : $"{what} {from} to {to}";
    }

    private static string Partitions(long count, string verb, List<string> names)
    {
        var text = CountText.Plural(count, "partition") + " " + verb;
        if (names.Count == 0) return text;
        var more = count > names.Count ? $" and {CountText.Grouped(count - names.Count)} more" : string.Empty;
        return $"{text} ({string.Join(", ", names)}{more})";
    }

    private static bool IsTrue(JsonElement detail, string name) =>
        detail.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.True;

    private static long? Number(JsonElement detail, string name) =>
        detail.TryGetProperty(name, out var value) && value.ValueKind != JsonValueKind.Null ? value.GetInt64() : null;

    private static IEnumerable<JsonElement> Items(JsonElement detail, string name) =>
        detail.TryGetProperty(name, out var value) && value.ValueKind != JsonValueKind.Null
            ? value.EnumerateArray()
            : Enumerable.Empty<JsonElement>();

    private static List<string> Strings(JsonElement detail, string name) =>
        Items(detail, name).Select(item => item.GetString() ?? string.Empty).ToList();

    /// <summary>A from, to, name or field value as text. Null or absent reads "none".</summary>
    private static string Value(JsonElement item, string name) =>
        !item.TryGetProperty(name, out var value) || value.ValueKind == JsonValueKind.Null ? "none"
        : value.ValueKind == JsonValueKind.String ? value.GetString()!
        : value.GetRawText();

    /// <summary>One logging setting of the Logging Settings Audit grid (#6387): the verdict on the lines it writes, what it
    /// unlocks, and the remedy worded for this server's hosting. A row whose file and running value disagree carries the
    /// restart note in its own column, so its remedy is not acted on blind.</summary>
    internal sealed class LoggingAuditRow
    {
        public string Setting { get; init; } = "";
        public string Verdict { get; init; } = "";
        public string? Value { get; init; }
        public string? Unit { get; init; }
        public string? Source { get; init; }
        public string? ChangeNeeds { get; init; }
        public string Unlocks { get; init; } = "";
        public string Recommended { get; init; } = "";
        public string CostNote { get; init; } = "";
        public string Remedy { get; init; } = "";
        public string PendingRestart { get; init; } = "";
    }

    /* #8664: the audit's wording is shared with the MCP reply, which names its own tools and fields. The Viewer has none of
       those, so each is swapped for the tab or column that shows the same thing. The settings grid sits above the audit on
       the same Overview tab. */
    private static readonly (string Tool, string Place)[] s_viewerPlaces =
    [
        ("get_pg_server_config's pending_restart_settings", "the settings grid above"),
        ("get_pg_server_config", "the settings grid above"),
        ("get_pg_plan_capture_readiness", "Vacuum panel 5"),
        ("get_pg_top_queries", "Activity > Query Shapes"),
        ("get_pg_blocking", "Activity > Blocking"),
        ("get_pg_write_stats", "the I/O tab"),
        ("get_pg_database_stats", "the per-database counters on Activity > Query Shapes"),
        ("get_pg_database_trend", "Activity > Trends"),
        ("get_pg_autovacuum_health", "Vacuum panel 3"),
        ("get_pg_log_events", "the log events read"),
        ("cost_note", "the Cost column"),
    ];

    /// <summary>The audit's text as the Viewer shows it: the MCP tool and field names it carries become the Viewer's own places.</summary>
    internal static string ViewerWording(string text)
    {
        foreach (var (tool, place) in s_viewerPlaces)
        {
            text = text.Replace(tool, place, StringComparison.Ordinal);
        }

        return text;
    }

    internal static LoggingAuditRow LoggingAudit(DarlingPgLoggingAudit.Facet f) => new()
    {
        Setting = f.Setting,
        Verdict = f.Verdict,
        Value = f.Value,
        Unit = f.Unit,
        Source = f.Source,
        ChangeNeeds = f.ChangeNeeds,
        Unlocks = ViewerWording(f.Unlocks),
        Recommended = ViewerWording(f.Recommended),
        CostNote = ViewerWording(f.CostNote),
        Remedy = ViewerWording(f.Remedy),
        PendingRestart = f.PendingRestart ? ViewerWording(f.RestartNote ?? "Yes") : string.Empty,
    };

    /// <summary>One relation of the Buffer Usage grid. All rows are one collection, so the time is the same on each.</summary>
    internal sealed class BufferUsageRow
    {
        public string? DatabaseName { get; init; }
        public string? RelationName { get; init; }
        public long Buffers { get; init; }
        public double PctOfPool { get; init; }
        public long DirtyBuffers { get; init; }
        public double PctDirty { get; init; }
        public double? AvgUsageCount { get; init; }
        public long PoolBuffersUsed { get; init; }
        public long PoolBuffersTotal { get; init; }
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
    }

    internal static BufferUsageRow BufferUsage(DarlingPgBufferUsageReader.PgBufferUsageRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        /* #7455: a word for the rows that have no name (another database, the shared catalogs), never a blank. */
        RelationName = row.RelationName ?? row.NameLabel,
        Buffers = row.Buffers,
        PctOfPool = Math.Round(row.PctOfPool, 1),
        DirtyBuffers = row.DirtyBuffers,
        PctDirty = Math.Round(row.PctDirty, 1),
        AvgUsageCount = row.AvgUsageCount is { } avgUsage ? Math.Round(avgUsage, 2) : null,
        PoolBuffersUsed = row.PoolBuffersUsed,
        PoolBuffersTotal = row.PoolBuffersTotal,
        CaptureTime = SnapshotTime(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
    };

    /// <summary>One predicate of the Predicate Stats grid. <see cref="Source"/> is the reader row the context menu acts on.</summary>
    internal sealed class PredicateStatRow
    {
        public string? DatabaseName { get; init; }
        public string? SchemaName { get; init; }
        public string? TableName { get; init; }
        public string? ColumnName { get; init; }
        public string? Operator { get; init; }
        public double? FilteredPct { get; init; }
        public long RowsEvaluated { get; init; }
        public double? WorstEstimateErrorRatio { get; init; }
        public double SampleRate { get; init; }
        public long QueryId { get; init; }
        /// <summary>#7428: what the Query ID cell shows: "no statement" for 0, else the id. The column sorts by <see cref="QueryId"/>, the number.</summary>
        public string QueryIdText { get; init; } = "";
        /// <summary>#7428: the captured statement text for the Statement column, or "(statement text not captured yet)" until the hourly capture reaches the id. Empty for 0, which names no statement. Derived, so it is not the reader's QueryText column.</summary>
        public string StatementText { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
        public required DarlingPgPredicateStatsReader.PgPredicateStatRow Source { get; init; }
    }

    internal static PredicateStatRow PredicateStat(DarlingPgPredicateStatsReader.PgPredicateStatRow row) => new()
    {
        DatabaseName = row.DatabaseName,
        SchemaName = row.SchemaName,
        TableName = row.TableName,
        ColumnName = row.ColumnName,
        Operator = row.Operator,
        FilteredPct = row.FilteredPct,
        RowsEvaluated = row.RowsEvaluated,
        WorstEstimateErrorRatio = row.WorstEstimateErrorRatio,
        SampleRate = row.SampleRate,
        QueryId = row.QueryId,
        QueryIdText = QueryIdText(row.QueryId),
        StatementText = row.QueryId == 0 ? "" : row.QueryText ?? "(statement text not captured yet)",
        CaptureTime = SnapshotTime(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
        Source = row,
    };

    /// <summary>One sequence of the Sequence Capacity grid (#12052). The figures are graded by <see cref="PgSequenceHeadroom"/>, the same function the MCP read uses.</summary>
    internal sealed class SequenceCapacityRow
    {
        public string? DatabaseName { get; init; }
        public string Sequence { get; init; } = "";
        /// <summary>The table and column the sequence feeds, or empty for a sequence nothing owns.</summary>
        public string Owner { get; init; } = "";
        public string? ColumnType { get; init; }
        public string? SequenceType { get; init; }
        public double? PercentUsed { get; init; }
        public decimal? ValuesRemaining { get; init; }
        /// <summary><c>sequence</c> or <c>column</c>: whose end the values run out at.</summary>
        public string LimitedBy { get; init; } = "";
        /// <summary>Warning or critical, or a word for a sequence that is not graded (cycling, not readable, unbounded). Empty for a healthy one.</summary>
        public string Band { get; init; } = "";
        public double? DaysToExhaustion { get; init; }
        /// <summary>Why the row has no figure: the grant that fixes an unreadable sequence, or a note on a cycling one. Empty when a figure shows.</summary>
        public string Note { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
        internal int Rank { get; init; }
    }

    /// <summary>The rows of the Sequence Capacity grid, fullest first: critical before warning before healthy, then the percent used. A sequence with no figure follows the graded ones.</summary>
    internal static List<SequenceCapacityRow> SequenceCapacity(IEnumerable<DarlingPgSequenceCapacityReader.PgSequenceRow> rows) =>
        rows.Select(row =>
            {
                var result = PgSequenceHeadroom.Evaluate(
                    row.LastValue, row.MinValue, row.MaxValue, row.IncrementBy, row.Cycle, row.Readable, row.ColumnType,
                    row.FirstValue, row.FirstAt, row.CapturedAt);
                var qualified = $"{row.SchemaName}.{row.SequenceName}";
                var note = result.Status switch
                {
                    "not_readable" => $"Not readable by the monitoring login. GRANT SELECT ON SEQUENCE {PgCommandName.Qualify(row.SchemaName, row.SequenceName)} TO <login> makes it readable.",
                    "cycling" => "Cycles, so it never runs out and is not graded.",
                    "unbounded" => "No distance to grade: a zero increment or equal bounds.",
                    _ => "",
                };
                return new SequenceCapacityRow
                {
                    DatabaseName = row.DatabaseName,
                    Sequence = qualified,
                    Owner = row.OwnerTable is null ? "" : $"{row.OwnerSchema}.{row.OwnerTable}.{row.OwnerColumn}",
                    ColumnType = row.ColumnType,
                    SequenceType = row.DataType,
                    PercentUsed = result.PercentUsed,
                    ValuesRemaining = result.ValuesRemaining,
                    LimitedBy = result.LimitedBy ?? "",
                    Band = result.Status == "ok" ? (result.Band == PgSequenceHeadroom.BandOk ? "" : result.Band ?? "") : result.Status.Replace('_', ' '),
                    DaysToExhaustion = result.DaysToExhaustion,
                    Note = note,
                    CaptureTime = SnapshotTime(row.CapturedAt),
                    CaptureTimeUtc = row.CapturedAt,
                    Rank = result.Status == "ok" ? PgSequenceHeadroom.Rank(result.Band) + 1 : 0,
                };
            })
            .OrderByDescending(r => r.Rank)
            .ThenByDescending(r => r.PercentUsed ?? -1)
            .ThenBy(r => r.Sequence, StringComparer.Ordinal)
            .ToList();

    /// <summary>One line of the pg_cron Jobs grid (#12103): a job with the outcome of the runs that finished in the window.</summary>
    internal sealed class PgCronJobDisplayRow
    {
        public string Job { get; init; } = "";
        public string Database { get; init; } = "";
        public string Schedule { get; init; } = "";
        public string Active { get; init; } = "";
        public long Runs { get; init; }
        public long Failures { get; init; }
        public double? AvgSeconds { get; init; }
        public double? MaxSeconds { get; init; }
        public string Outcome { get; init; } = "";
        public bool HasFailures => Failures > 0;
        public string LastRunEnded { get; init; } = "";
        public DateTime? LastRunEndedUtc { get; init; }
        /// <summary>The newest failure's message, or the reason a job shows no run.</summary>
        public string Detail { get; init; } = "";
    }

    /// <summary>The rows of the pg_cron Jobs grid, failing jobs first then the job name, as <c>get_pg_cron_jobs</c> lists them (#12103).</summary>
    internal static List<PgCronJobDisplayRow> PgCronJobs(IEnumerable<DarlingPgCronJobReader.PgCronJobRow> rows) =>
        rows.OrderByDescending(r => r.Failures > 0)
            .ThenByDescending(r => r.LastFailureEnd ?? DateTime.MinValue)
            .ThenBy(r => r.JobName ?? "", StringComparer.Ordinal)
            .Select(r => new PgCronJobDisplayRow
            {
                Job = r.JobName ?? r.JobId.ToString(CultureInfo.InvariantCulture),
                Database = r.DatabaseName ?? "",
                Schedule = r.Schedule ?? "",
                Active = r.Active is bool active ? (active ? "Yes" : "No") : "",
                Runs = r.Runs,
                Failures = r.Failures,
                AvgSeconds = r.AvgDurationSeconds,
                MaxSeconds = r.MaxDurationSeconds,
                Outcome = r.LastRunStatus ?? "",
                LastRunEnded = SnapshotTime(r.LastRunEnd),
                LastRunEndedUtc = r.LastRunEnd,
                Detail = r.LastFailureMessage
                    ?? (!r.InJobList ? "Unscheduled: no longer in cron.job, its stored runs remain." : r.LastRunStatus is null ? "No finished run in this window." : ""),
            })
            .ToList();

    /// <summary>One finding of the Index Gaps grid (#12137): a duplicate or overlapping index, or a foreign key with no supporting index, from the newest stored capture.</summary>
    internal sealed class IndexGapRow
    {
        public string? DatabaseName { get; init; }
        /// <summary>Duplicate, Overlapping or Foreign key.</summary>
        public string Kind { get; init; } = "";
        public string Table { get; init; } = "";
        /// <summary>The redundant index, or the constraint of a foreign key.</summary>
        public string Subject { get; init; } = "";
        public string? Columns { get; init; }
        /// <summary>The index that makes the redundant one unnecessary, or the referenced table of a foreign key.</summary>
        public string CoveredBy { get; init; } = "";
        public long? SizeBytes { get; init; }
        public string Size { get; init; } = "";
        /// <summary>The referencing table's size for a foreign key, whose scan is as long as the table.</summary>
        public long? TableBytes { get; init; }
        public string TableSize { get; init; } = "";
        public long? Scans { get; init; }
        public long? CoveringScans { get; init; }
        /// <summary>Yes when the redundant index backs no constraint and is not the replica identity. Empty for a foreign key.</summary>
        public string CanItGo { get; init; } = "";
        public string Fix { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
        internal int Rank { get; init; }
    }

    /// <summary>The rows of the Index Gaps grid: duplicates first, then overlaps, then foreign keys, a droppable index before one that is not, the largest first. Scan counts come from the usage collector and are blank for an index it has no row for.</summary>
    internal static List<IndexGapRow> IndexGaps(IEnumerable<DarlingPgIndexGapsReader.PgIndexGapRow> rows) =>
        rows.Select(r =>
            {
                var foreignKey = r.Kind == PgIndexGapsCollector.KindForeignKey;
                return new IndexGapRow
                {
                    DatabaseName = r.DatabaseName,
                    Kind = r.Kind == PgIndexGapsCollector.KindDuplicate ? "Duplicate" : foreignKey ? "Foreign key" : "Overlapping",
                    Table = $"{r.SchemaName}.{r.TableName}",
                    Subject = (foreignKey ? r.ConstraintName : r.IndexName) ?? "",
                    Columns = r.IndexColumns,
                    CoveredBy = foreignKey ? $"{r.ReferencedSchema}.{r.ReferencedTable}" : r.CoveringIndexName ?? "",
                    SizeBytes = foreignKey ? null : r.IndexBytes,
                    Size = foreignKey || r.IndexBytes is null ? "" : Bytes(r.IndexBytes.Value),
                    TableBytes = foreignKey ? r.TableBytes : null,
                    TableSize = foreignKey && r.TableBytes is { } tableBytes ? Bytes(tableBytes) : "",
                    Scans = foreignKey ? null : r.Scans,
                    CoveringScans = foreignKey ? null : r.CoveringScans,
                    CanItGo = foreignKey ? "" : r.Droppable == true ? "Yes" : "No: backs a constraint or the replica identity, or enforces uniqueness the covering index does not",
                    Fix = DarlingPgIndexGapsReader.FixStatement(r) ?? "",
                    CaptureTime = SnapshotTime(r.CapturedAt),
                    CaptureTimeUtc = r.CapturedAt,
                    Rank = r.Kind == PgIndexGapsCollector.KindDuplicate ? 0 : foreignKey ? 2 : 1,
                };
            })
            .OrderBy(r => r.Rank)
            .ThenByDescending(r => r.CanItGo == "Yes")
            .ThenByDescending(r => r.SizeBytes ?? r.TableBytes ?? 0)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.Table, StringComparer.Ordinal)
            .ThenBy(r => r.Subject, StringComparer.Ordinal)
            .ToList();
    /// <summary>One line of the Logical Subscriptions grid (#12101): a subscription's state, lag and the errors that accrued in the window.</summary>
    internal sealed class SubscriptionRow
    {
        public string? DatabaseName { get; init; }
        public string? SubscriptionName { get; init; }
        /// <summary>streaming, no worker or disabled: the states <c>get_pg_subscriptions</c> returns, as words.</summary>
        public string State { get; init; } = "";
        public string SyncWorkers { get; init; } = "";
        /// <summary>Seconds since the publisher last reported an end position. Blank when the subscription has reported none, never drawn as zero.</summary>
        public string Lag { get; init; } = "";
        public double LagSort { get; init; }
        /// <summary>Blank below PostgreSQL 15, which has no error counters. It is unknown there, not zero.</summary>
        public string ApplyErrors { get; init; } = "";
        public long ApplyErrorsSort { get; init; }
        public string SyncErrors { get; init; } = "";
        public long SyncErrorsSort { get; init; }
        /// <summary>The sequence synchronization worker's errors (#12284). Blank below PostgreSQL 19, which has no such worker. It is unknown there, not zero.</summary>
        public string SyncSeqErrors { get; init; } = "";
        public long SyncSeqErrorsSort { get; init; }
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
        /// <summary>True for a subscription the analysis flags: no apply worker, or errors that continue. The row is tinted.</summary>
        public bool IsStalled { get; init; }
        /// <summary>True when the lag is at or over the replay lag at which a standby counts as stalled. The row is tinted.</summary>
        public bool IsLagging { get; init; }
    }

    /// <summary>The Logical Subscriptions grid's rows, stalled ones first and then by name, from the reader <c>get_pg_subscriptions</c> shares.</summary>
    internal static List<SubscriptionRow> Subscriptions(IEnumerable<DarlingPgSubscriptionReader.PgSubscriptionRow> rows) =>
        rows.Select(r => new SubscriptionRow
        {
            DatabaseName = r.DatabaseName,
            SubscriptionName = r.SubscriptionName,
            State = r.State == DarlingPgSubscriptionReader.StateNoWorker ? "no worker" : r.State,
            SyncWorkers = r.SyncWorkerCount is int w ? w.ToString("N0", CultureInfo.CurrentCulture) : "",
            Lag = r.LagSeconds is double lag ? lag.ToString("N1", CultureInfo.CurrentCulture) + " s" : "",
            LagSort = r.LagSeconds ?? -1,
            ApplyErrors = r.ApplyErrorsInWindow is long a ? a.ToString("N0", CultureInfo.CurrentCulture) : "",
            ApplyErrorsSort = r.ApplyErrorsInWindow ?? -1,
            SyncErrors = r.SyncErrorsInWindow is long s ? s.ToString("N0", CultureInfo.CurrentCulture) : "",
            SyncErrorsSort = r.SyncErrorsInWindow ?? -1,
            SyncSeqErrors = r.SyncSeqErrorsInWindow is long q ? q.ToString("N0", CultureInfo.CurrentCulture) : "",
            SyncSeqErrorsSort = r.SyncSeqErrorsInWindow ?? -1,
            CaptureTime = SnapshotTime(r.CapturedAt),
            CaptureTimeUtc = r.CapturedAt,
            IsStalled = PerformanceMonitor.Darling.Analysis.PgTargetSubscriptionStalledFinding.Decide([r]) is not null,
            IsLagging = r.LagSeconds >= PerformanceMonitor.Analysis.PostgresOutagePredictorThresholds.StandbyReplayLagSeconds,
        })
        .OrderByDescending(r => r.IsStalled)
        .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
        .ThenBy(r => r.SubscriptionName, StringComparer.Ordinal)
        .ToList();

    /// <summary>One row of the PgBouncer Pools grid (#12844).</summary>
    internal sealed class BouncerPoolRow
    {
        public string PgBouncer { get; init; } = "";
        public string Database { get; init; } = "";
        public string User { get; init; } = "";
        public string Mode { get; init; } = "";
        public string Active { get; init; } = "";
        public long? ActiveSort { get; init; }
        public string Waiting { get; init; } = "";
        public long? WaitingSort { get; init; }
        public string Longest { get; init; } = "";
        public long? LongestSort { get; init; }
        public string Servers { get; init; } = "";
        public long? ServersSort { get; init; }
        public string Idle { get; init; } = "";
        public long? IdleSort { get; init; }
        public string Size { get; init; } = "";
        public long? SizeSort { get; init; }
        public string Host { get; init; } = "";
        /// <summary>True for a client waiting 10 s or more. The row is tinted.</summary>
        public bool IsWarning { get; init; }
    }

    /// <summary>One row of the PgBouncer Traffic grid (#12844).</summary>
    internal sealed class BouncerTrafficRow
    {
        public string PgBouncer { get; init; } = "";
        public string Database { get; init; } = "";
        public string Queries { get; init; } = "";
        public double? QueriesSort { get; init; }
        public string Transactions { get; init; } = "";
        public double? TransactionsSort { get; init; }
        public string QueryMs { get; init; } = "";
        public double? QueryMsSort { get; init; }
        public string WaitMs { get; init; } = "";
        public double? WaitMsSort { get; init; }
        public string Received { get; init; } = "";
        public long? ReceivedSort { get; init; }
        public string Sent { get; init; } = "";
        public long? SentSort { get; init; }
    }

    /// <summary>One row of the PgBouncer Clients grid (#12844).</summary>
    internal sealed class BouncerClientRow
    {
        public string PgBouncer { get; init; } = "";
        public string State { get; init; } = "";
        public string Database { get; init; } = "";
        public string User { get; init; } = "";
        public string Application { get; init; } = "";
        public string Address { get; init; } = "";
        public string Clients { get; init; } = "";
        public long ClientsSort { get; init; }
        public string Longest { get; init; } = "";
        public long? LongestSort { get; init; }
    }

    /// <summary>One row of the PgBouncer Console grid (#12844).</summary>
    internal sealed class BouncerConsoleRow
    {
        public string Address { get; init; } = "";
        public string Status { get; init; } = "";
        public string Version { get; init; } = "";
        public string Clients { get; init; } = "";
        public long? ClientsSort { get; init; }
        public string Limit { get; init; } = "";
        public long? LimitSort { get; init; }
        public string Seen { get; init; } = "";
        public DateTime SeenUtc { get; init; }
    }

    private const long BouncerWarningWaitUs = 10_000_000;

    private static string BouncerText(string? text) => string.IsNullOrEmpty(text) ? PatroniNone : text;

    private static string BouncerCount(long? value) => value is long v ? v.ToString("N0", CultureInfo.CurrentCulture) : PatroniNone;

    private static string BouncerNumber(double? value, string format) =>
        value is double v ? v.ToString(format, CultureInfo.CurrentCulture) : PatroniNone;

    private static string BouncerWait(long? microseconds) =>
        microseconds is long us ? Milliseconds((long)Math.Round(us / 1000.0)) : PatroniNone;

    private static string BouncerBytes(long? value) => value is long v ? Bytes(v) : PatroniNone;

    /// <summary>The PgBouncer sub-tab shows for a server with a stored address or with rows in the window.</summary>
    internal static bool BouncerShows(bool hasAddress, int rows) => hasAddress || rows > 0;

    /// <summary>The PgBouncer column is for an answer that holds more than one address.</summary>
    internal static bool BouncerAddressColumnShown(IEnumerable<string> addresses) =>
        addresses.Distinct(StringComparer.Ordinal).Skip(1).Any();

    /// <summary>The pools in the order given.</summary>
    internal static List<BouncerPoolRow> BouncerPools(IEnumerable<DarlingPgBouncerReader.PoolRow> pools) =>
        pools.Select(p => new BouncerPoolRow
        {
            PgBouncer = p.Address,
            Database = BouncerText(p.Database),
            User = BouncerText(p.Username),
            Mode = p.Paused == true
                ? string.IsNullOrEmpty(p.PoolMode) ? "paused" : p.PoolMode + ", paused"
                : BouncerText(p.PoolMode),
            Active = BouncerCount(p.ClientsActive),
            ActiveSort = p.ClientsActive,
            Waiting = BouncerCount(p.ClientsWaiting),
            WaitingSort = p.ClientsWaiting,
            Longest = BouncerWait(p.MaxWaitUs),
            LongestSort = p.MaxWaitUs,
            Servers = BouncerCount(p.ServersActive),
            ServersSort = p.ServersActive,
            Idle = BouncerCount(p.ServersIdle),
            IdleSort = p.ServersIdle,
            Size = BouncerCount(p.PoolSize),
            SizeSort = p.PoolSize,
            Host = BouncerText(DarlingPgBouncerReader.Backend(p.BackendHost, p.BackendPort)),
            IsWarning = p.ClientsWaiting > 0 && p.MaxWaitUs >= BouncerWarningWaitUs,
        })
        .ToList();

    internal static List<BouncerTrafficRow> BouncerTraffic(IEnumerable<DarlingPgBouncerReader.TrafficRow> traffic) =>
        traffic.Select(t => new BouncerTrafficRow
        {
            PgBouncer = t.Address,
            Database = BouncerText(t.Database),
            Queries = BouncerNumber(t.QueriesPerSecond, "N2"),
            QueriesSort = t.QueriesPerSecond,
            Transactions = BouncerNumber(t.TransactionsPerSecond, "N2"),
            TransactionsSort = t.TransactionsPerSecond,
            QueryMs = BouncerNumber(t.AvgQueryUs / 1000.0, "N1"),
            QueryMsSort = t.AvgQueryUs,
            WaitMs = BouncerNumber(t.AvgWaitUs / 1000.0, "N1"),
            WaitMsSort = t.AvgWaitUs,
            Received = BouncerBytes(t.ReceivedBytes),
            ReceivedSort = t.ReceivedBytes,
            Sent = BouncerBytes(t.SentBytes),
            SentSort = t.SentBytes,
        })
        .ToList();

    internal static List<BouncerClientRow> BouncerClients(IEnumerable<DarlingPgBouncerReader.ClientRow> clients) =>
        clients.Select(c => new BouncerClientRow
        {
            PgBouncer = c.Address,
            State = c.IsOther ? "All other groups" : BouncerText(c.State),
            Database = BouncerText(c.Database),
            User = BouncerText(c.Username),
            Application = BouncerText(c.Application),
            Address = BouncerText(c.ClientAddr),
            Clients = BouncerCount(c.Clients),
            ClientsSort = c.Clients,
            Longest = BouncerWait(c.MaxWaitUs),
            LongestSort = c.MaxWaitUs,
        })
        .ToList();

    internal static List<BouncerConsoleRow> BouncerConsoles(IEnumerable<DarlingPgBouncerReader.ConsoleRow> consoles) =>
        consoles.Select(c => new BouncerConsoleRow
        {
            Address = c.Address,
            Status = c.Status == "ok" ? "OK" : BouncerText(c.Message),
            Version = BouncerText(c.Version),
            Clients = BouncerCount(c.Clients),
            ClientsSort = c.Clients,
            Limit = BouncerCount(c.MaxClientConn),
            LimitSort = c.MaxClientConn,
            Seen = SnapshotTime(c.SeenAtUtc),
            SeenUtc = c.SeenAtUtc,
        })
        .ToList();

    /// <summary>The line above the PgBouncer charts. Only a window that ends about now can be behind.</summary>
    internal static string BouncerStaleNote(DateTime collectedAtUtc, DateTime endUtc, DateTime nowUtc) =>
        nowUtc - endUtc <= DarlingPgBouncerReader.StaleAfter && nowUtc - collectedAtUtc > DarlingPgBouncerReader.StaleAfter
            ? $"Last read {SnapshotTime(collectedAtUtc)}, more than 5 minutes ago."
            : "";

    /// <summary>The line at the top of the tab and its tooltip: the failed, old or unread newest run, and the addresses whose figures are of one
    /// process of several.</summary>
    internal static (string Text, string? Detail) BouncerTopNote(
        DarlingPgBouncerReader.ConsoleFailure? failure, string stale, DarlingPgBouncerReader.SharedPort? shared, bool runRead = true)
    {
        var detail = JoinNotes(failure?.Message ?? "", shared?.FiguresMessage ?? "");
        var run = failure?.Line ?? JoinNotes(stale, runRead ? "" : DarlingPgBouncerReader.RunUnread);
        return (JoinNotes(run, shared?.FiguresLine ?? ""), detail.Length == 0 ? null : detail);
    }

    /// <summary>The line above the pools: the run they are from when the newest one failed, and how many were cut.</summary>
    internal static string BouncerPoolsNote(int shown, int total, DateTime? olderRunUtc) =>
        JoinNotes(
            olderRunUtc is { } at ? $"Read {SnapshotTime(at)}." : "",
            DarlingPgBouncerReader.CutNote(shown, total, "pools, the most waiting first"));

    /// <summary>The line above the traffic: the addresses without figures, and how many rows were cut.</summary>
    internal static string BouncerTrafficNote(DarlingPgBouncerReader.TrafficPage traffic, DarlingPgBouncerReader.SharedPort? shared) =>
        JoinNotes(shared?.Line ?? "", DarlingPgBouncerReader.CutNote(traffic.Rows.Count, traffic.Total, "databases, the busiest first"));

    /// <summary>The line above the clients: when they were read, whether there were any, and what is missing.</summary>
    internal static string BouncerClientsNote(DarlingPgBouncerReader.ClientPage clients) =>
        clients.CollectedAtUtc is not { } at
            ? "No client list is stored in this window."
            : JoinNotes(
                clients.Rows.Count == 0 ? $"No client was connected at {SnapshotTime(at)}." : $"Read {SnapshotTime(at)}.",
                DarlingPgBouncerReader.CutNote(clients.Rows.Count, clients.RowsTotal, "groups, the largest first"),
                clients.Truncated ? DarlingPgBouncerReader.ClientsTruncatedNote : "");

    private static string JoinNotes(params string[] notes) => string.Join(" ", notes.Where(n => n.Length > 0));

    /// <summary>One member of the Patroni Cluster grid (#12875).</summary>
    internal sealed class PatroniMemberRow
    {
        public string Member { get; init; } = "";
        public string Role { get; init; } = "";
        public string State { get; init; } = "";
        public string Lag { get; init; } = "";
        public long LagSort { get; init; }
        public long? Timeline { get; init; }
        /// <summary>True for a state other than running, streaming or archive recovery. The row is tinted.</summary>
        public bool IsUnhealthy { get; init; }
    }

    /// <summary>One line of the Promotions grid (#12875).</summary>
    internal sealed class PatroniPromotionRow
    {
        public string Time { get; init; } = "";
        public DateTime TimeUtc { get; init; }
        public string NewLeader { get; init; } = "";
        public long Timeline { get; init; }
    }

    private const string PatroniNone = "\u2014";

    /// <summary>Leader first, then by name. The leader has no lag, and a replica's missing lag is unknown.</summary>
    internal static List<PatroniMemberRow> PatroniMembers(IEnumerable<DarlingPgPatroniReader.PgPatroniMemberRow> members) =>
        members.Select(m =>
            {
                var leads = m.Role is "leader" or "standby_leader" or "promoted";
                return new PatroniMemberRow
                {
                    Member = m.Name ?? PatroniNone,
                    Role = m.Role ?? PatroniNone,
                    State = m.State ?? PatroniNone,
                    Lag = leads ? PatroniNone : m.LagBytes is long lag ? Bytes(lag) : "unknown",
                    LagSort = leads ? -2 : m.LagBytes ?? -1,
                    Timeline = m.Timeline,
                    IsUnhealthy = m.State is not (null or "" or "running" or "streaming" or "in archive recovery"),
                };
            })
            .OrderByDescending(r => r.LagSort == -2)
            .ThenBy(r => r.Member, StringComparer.Ordinal)
            .ToList();

    /// <summary>The history rows in the reader's order, newest first, with times in the display zone.</summary>
    internal static List<PatroniPromotionRow> PatroniPromotions(IEnumerable<DarlingPgPatroniReader.PgPatroniHistoryRow> history) =>
        history.Select(h => new PatroniPromotionRow
        {
            Time = h.EventTimeUtc is null ? PatroniNone : SnapshotTime(h.EventTimeUtc),
            TimeUtc = h.EventTimeUtc ?? DateTime.MinValue,
            NewLeader = string.IsNullOrEmpty(h.NewLeader) ? PatroniNone : h.NewLeader,
            Timeline = h.Timeline,
        })
        .ToList();

    /// <summary>The line above the Patroni grids, empty when there is nothing to say.</summary>
    internal static string PatroniNote(
        DarlingPgPatroniReader.PgPatroniSnapshot? snapshot, DarlingPgPatroniReader.PgPatroniRun? run, DateTime endUtc, bool runRead = true)
    {
        var lines = new List<string>();
        if (snapshot?.Paused == true)
        {
            lines.Add("Failover is paused.");
        }

        if (snapshot is not null)
        {
            /* A range can end later today, and the age of a snapshot is never measured from a time that has not come yet.
               "Ago" is wrong for a range that ended in the past, so that one gets the time only. */
            var nowUtc = DateTime.UtcNow;
            var asOfUtc = endUtc < nowUtc ? endUtc : nowUtc;
            var stale = nowUtc - asOfUtc <= DarlingPgPatroniReader.StaleAfter && asOfUtc - snapshot.CollectionTimeUtc > DarlingPgPatroniReader.StaleAfter;
            lines.Add($"Read at {SnapshotTime(snapshot.CollectionTimeUtc)}{(stale ? ", more than 5 minutes ago" : "")}.");
        }

        if (run?.Failure is { } failure)
        {
            lines.Add(failure);
        }

        if (!runRead)
        {
            lines.Add(snapshot is null
                ? "No Patroni snapshot is stored, and why is not known: the collector's state could not be read."
                : "The newest run could not be read, so its error is not known.");
        }

        if (snapshot is null && lines.Count == 0)
        {
            lines.Add("No Patroni snapshot is stored up to this time.");
        }

        return string.Join(" ", lines);
    }

    /// <summary>The line above the promotions grid: the history could not be read, its newest run failed (the error is the tooltip), or older promotions are not listed. Empty for none of them.</summary>
    internal static ViewerServerTab.PanelNoteText PatroniHistoryNote(DarlingPgPatroniReader.PgPatroniRun? run, bool truncated, bool runRead = true, bool historyRead = true)
    {
        if (!historyRead)
        {
            return new("The promotion history could not be read.", run?.Failure);
        }

        var older = truncated ? "Older promotions are not shown." : "";
        return run?.Failure is { } failure
            ? new($"The newest read of the promotion history failed. {older}".TrimEnd(), failure)
            : new(runRead ? older : $"The newest history run could not be read, so promotions can be missing. {older}".TrimEnd(), null);
    }

    /// <summary>One running autovacuum worker of the newest sample (#12132). A run is one pid in one transaction, so <see cref="Running"/> counts from the worker's own transaction start.</summary>
    internal sealed class AutovacuumWorkerRow
    {
        public string Database { get; init; } = "";
        public string Table { get; init; } = "";
        /// <summary>Vacuum, anti-wraparound vacuum or analyze.</summary>
        public string Kind { get; init; } = "";
        public string Phase { get; init; } = "";
        /// <summary>Heap blocks scanned of the table's total, blank for an analyze or a run with no progress row.</summary>
        public string Scanned { get; init; } = "";
        public string IndexPasses { get; init; } = "";
        public string Running { get; init; } = "";
        public double RunningSort { get; init; }
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
    }

    /// <summary>The workers of the newest autovacuum sample, longest running first. A NULL-pid row is an idle sample and has no worker to show.</summary>
    internal static List<AutovacuumWorkerRow> AutovacuumWorkers(IEnumerable<DarlingPgAutovacuumWorkersReader.PgAutovacuumWorkerRow> rows) =>
        rows.Where(r => r.Pid is not null)
            .Select(r =>
            {
                var running = r.XactStart is { } started ? (r.CapturedAt - started).TotalSeconds : (double?)null;
                return new AutovacuumWorkerRow
                {
                    Database = r.Datname ?? "",
                    Table = r.Relation ?? "",
                    Kind = r.Phase == PgAutovacuumPhase.BrinSummarize ? "BRIN summarize" : r.IsAnalyze == true ? "Analyze" : r.ToPreventWraparound == true ? "Anti-wraparound vacuum" : "Vacuum",
                    Phase = r.Phase ?? "",
                    Scanned = r.HeapBlksTotal is > 0 && r.HeapBlksScanned is { } scanned ? $"{(double)scanned / r.HeapBlksTotal.Value:P0}" : "",
                    IndexPasses = r.IndexVacuumCount is { } passes ? passes.ToString("N0", CultureInfo.InvariantCulture) : "",
                    Running = running is { } seconds ? DurationText(seconds) : "",
                    RunningSort = running ?? -1,
                    CaptureTime = SnapshotTime(r.CapturedAt),
                    CaptureTimeUtc = r.CapturedAt,
                };
            })
            .OrderByDescending(r => r.RunningSort)
            .ThenBy(r => r.Table, StringComparer.Ordinal)
            .ToList();

    /// <summary>One operation of the Operation Progress grid (#12756). A figure the operation's phase does not have shows the dash.</summary>
    internal sealed class ProgressRow
    {
        public string Operation { get; init; } = "";
        public string Command { get; init; } = "";
        public string Relation { get; init; } = "";
        public string Database { get; init; } = "";
        public string Phase { get; init; } = "";
        /// <summary>Running, or Finished once the collector no longer sees it, however it ended.</summary>
        public string State { get; init; } = "";
        public string Percent { get; init; } = "";
        public double? PercentSort { get; init; }
        public string Done { get; init; } = "";
        public long? DoneSort { get; init; }
        public string Total { get; init; } = "";
        public long? TotalSort { get; init; }
        public string Unit { get; init; } = "";
        public string NotMovedFor { get; init; } = "";
        public double? NotMovedForSort { get; init; }
        public string WaitingOnPid { get; init; } = "";
        public int? WaitingOnPidSort { get; init; }
        public string Pid { get; init; } = "";
        public int? PidSort { get; init; }
        public string FirstSeen { get; init; } = "";
        public DateTime FirstSeenUtc { get; init; }
        public string LastSeen { get; init; } = "";
        public DateTime LastSeenUtc { get; init; }
        public string LastMoved { get; init; } = "";
        public DateTime LastMovedUtc { get; init; }
    }

    /// <summary>The rows of the Operation Progress grid, in the reader's order.</summary>
    internal static List<ProgressRow> Progress(IEnumerable<DarlingPgProgressReader.PgProgressRow> rows) =>
        rows.Select(r =>
        {
            var unmoved = r.Running ? (r.LastSeen - r.LastMoved).TotalSeconds : (double?)null;
            string Amount(long? value) => value is not { } v ? NotApplicableText : r.Unit == "bytes" ? Bytes(v) : Count(v);
            string Id(int? value) => value?.ToString(CultureInfo.InvariantCulture) ?? NotApplicableText;
            return new ProgressRow
            {
                Operation = r.Operation ?? "",
                Command = r.Command ?? "",
                Relation = r.Relation ?? "",
                Database = r.Datname ?? "",
                Phase = r.Phase ?? "",
                State = r.Running ? "Running" : "Finished",
                Percent = r.Percent is { } percent ? string.Create(CultureInfo.CurrentCulture, $"{percent:N1}%") : NotApplicableText,
                PercentSort = r.Percent,
                Done = Amount(r.Done),
                DoneSort = r.Done,
                Total = Amount(r.Total),
                TotalSort = r.Total,
                Unit = r.Unit ?? "",
                NotMovedFor = unmoved is { } seconds ? DurationText(seconds) : NotApplicableText,
                NotMovedForSort = unmoved,
                WaitingOnPid = Id(r.WaitingOnPid),
                WaitingOnPidSort = r.WaitingOnPid,
                Pid = Id(r.Pid),
                PidSort = r.Pid,
                FirstSeen = Timestamp(r.FirstSeen),
                FirstSeenUtc = r.FirstSeen,
                LastSeen = Timestamp(r.LastSeen),
                LastSeenUtc = r.LastSeen,
                LastMoved = Timestamp(r.LastMoved),
                LastMovedUtc = r.LastMoved,
            };
        })
        .ToList();

    /// <summary>
    /// The note over the Operation Progress grid. With no rows it tells a collector that ran and saw nothing from one with no successful run in the window.
    /// </summary>
    internal static string ProgressNote(int shown, int operations, int runs)
    {
        if (shown == 0)
        {
            return runs > 0
                ? $"No index build, ANALYZE, CLUSTER, base backup or COPY was running in {CountText.Plural(runs, "sample")} in this window. One shorter than a minute can fall between two samples."
                : "No successful pg_progress run in this window. The collector runs every minute, so a server it has not reached yet has none.";
        }

        return (operations > shown ? $"{shown} of {operations} operations shown, running ones first. " : $"{CountText.Plural(shown, "operation")}, running ones first. ")
            + "Percent is of the current phase. Finished only means the operation is gone, so it may have failed or been cancelled.";
    }

    /// <summary>One recommendation of the vacuum advice (#12362 part C), the same item <c>get_pg_autovacuum_health</c> serves under <c>recommendations</c>. <see cref="Sql"/> is blank for advice a managed engine takes through its parameter group.</summary>
    internal sealed class VacuumAdviceRow
    {
        public string Scope { get; init; } = "";
        public string Database { get; init; } = "";
        public string Table { get; init; } = "";
        public string Summary { get; init; } = "";
        /// <summary>The statement for a DBA to review and apply. Nothing in the product runs it.</summary>
        public string Sql { get; init; } = "";
    }

    /// <summary>The rows of the Recommendations grid, in the order the shared builder gave them.</summary>
    internal static List<VacuumAdviceRow> VacuumAdvice(DarlingPgVacuumAdvice.Section section) =>
        section.Result.Items
            .Select(i => new VacuumAdviceRow
            {
                Scope = i.Scope,
                Database = i.Database ?? "",
                Table = string.IsNullOrEmpty(i.Target) ? (i.Scope == "server" ? "whole server" : "") : i.Target,
                Summary = i.Summary,
                Sql = i.Sql ?? "",
            })
            .ToList();

    /* #12805: a long panel note shows only its first sentence, so each note below puts its warning there. */

    /// <summary>The Server Config panel's note: the settings waiting for a restart first, then how many differ from the default.</summary>
    internal static string ServerConfigNote(int chosen, IReadOnlyList<string> pendingRestart)
    {
        ArgumentNullException.ThrowIfNull(pendingRestart);

        var parts = new List<string>();
        if (pendingRestart.Count > 0)
        {
            parts.Add($"{CountText.Plural(pendingRestart.Count, "setting")} {(pendingRestart.Count == 1 ? "is" : "are")} waiting for a restart: "
                + string.Join(", ", pendingRestart) + ". The server uses the old value until it restarts.");
        }

        if (chosen > 0)
        {
            parts.Add($"{CountText.Plural(chosen, "setting")} {(chosen == 1 ? "differs" : "differ")} from the compiled-in default. The rest are not listed.");
        }

        return string.Join(" ", parts);
    }

    /// <summary>The Table Bloat panel's note: the rows with no estimate first, because they show a dash.</summary>
    internal static string TableBloatNote(int rows, int suppressed) => suppressed == 0
        ? "Bloat is estimated from column statistics, and the table is never read. Confirm it with pgstattuple before you rewrite a table."
        : $"{suppressed} of {CountText.Plural(rows, "row")} {(suppressed == 1 ? "has" : "have")} no usable estimate and {(suppressed == 1 ? "shows" : "show")} a dash, see the Confidence column. "
          + "Bloat is estimated from column statistics, and the table is never read. If most of them say 'no column statistics', the monitoring login "
          + "cannot SELECT these tables: pg_stats is filtered by SELECT privilege and pg_monitor does not grant it, so granting pg_read_all_data "
          + "(PostgreSQL 14+) fixes the whole instance at once.";

    /// <summary>The Replication panel's note: how many standbys, how many of them dropped out of some samples, and the worst backlog.</summary>
    internal static string ReplicationStatsNote(int standbys, int disconnecting, long worstBytes) =>
        CountText.Plural(standbys, "standby connection")
        + (disconnecting == 0 ? ""
            : standbys == 1 ? ", missing from some samples, so it has been disconnecting"
            : $", {disconnecting} missing from some samples, so {(disconnecting == 1 ? "it has" : "they have")} been disconnecting")
        + $". The largest backlog in this window was {Bytes(worstBytes)} of unapplied WAL.";

    /// <summary>The Column Statistics panel's note. What the login cannot read is in the first sentence, so a partial list never reads as the whole server.</summary>
    internal static string ColumnStatsNote(int rows, int skewed, PgColumnStatsCoverageVerdict coverage)
    {
        if (rows == 0)
        {
            return coverage.Arm switch
            {
                PgColumnStatsCoverageArm.StatisticsNotVisible => "The monitoring login cannot read the column statistics of these tables. ",
                PgColumnStatsCoverageArm.CollectionFault => "No column statistics were stored although the login can read some, so this is a collection fault. ",
                PgColumnStatsCoverageArm.BelowSizeFloor => "No table is large enough for this collector to read. ",
                _ => "No column statistics collected, so nothing is known here. ",
            } + coverage.Message;
        }

        return $"{CountText.Plural(skewed, "column")} {(skewed == 1 ? "has" : "have")} one value covering a quarter or more of the table"
            + (coverage.Arm == PgColumnStatsCoverageArm.PartialVisibility ? ", and some tables are missing because the monitoring login cannot read their statistics" : "")
            + ". One plan can suit most values and fail for that one. Rows are ranked by suspicion. A negative Distinct is a ratio of the row count. "
            + coverage.Message;
    }

    /// <summary>The Autovacuum Workers note: a window in which every worker was busy at some point says so first.</summary>
    internal static string AutovacuumWorkersNote(string newest, string windowLine, long saturatedSamples) =>
        saturatedSamples > 0 ? windowLine + ". " + newest + "." : newest + ". " + windowLine + ".";

    internal const string NoVacuumAdviceText = "No vacuum recommendations for this window.";

    /// <summary>
    /// The note over the Recommendations grid, in the words the web page and <c>get_pg_autovacuum_health</c> use: the basis, that the advice is never run
    /// by the product, what limits it, that more tables fell behind than shown when the read was cut, and the large-table caveat when there is advice.
    /// </summary>
    internal static string VacuumAdviceNote(DarlingPgVacuumAdvice.Section section, string emptyText = NoVacuumAdviceText)
    {
        /* #12805: a long note shows its first sentence, so what the advice is missing, the answer and a cut read come before the caveats. */
        var parts = new List<string>();
        /* #13021: a range nobody watched is said first. */
        var unwatched = section.Result.Items.Count == 0 && emptyText != NoVacuumAdviceText;
        if (unwatched)
        {
            parts.Add(emptyText);
        }

        if (!string.IsNullOrEmpty(section.Result.Limits))
        {
            parts.Add(section.Result.Limits);
        }

        if (section.Result.Items.Count == 0 && !unwatched)
        {
            parts.Add(emptyText);
        }

        if (section.TablesTruncated)
        {
            parts.Add("More tables fell behind than shown.");
        }

        parts.Add(section.Result.Basis.TrimEnd('.') + ".");

        if (!string.IsNullOrEmpty(section.Result.FreezeListNote))
        {
            parts.Add(section.Result.FreezeListNote);
        }

        if (section.Result.Items.Count > 0)
        {
            parts.Add(section.Result.LargeTableNote);
        }

        return string.Join(" ", parts.Where(p => p.Length > 0).Select(p => char.ToUpperInvariant(p[0]) + p[1..]));
    }

    private static string DurationText(double seconds) => seconds switch
    {
        < 90 => $"{seconds:0} s",
        < 5400 => $"{seconds / 60:0} min",
        < 172800 => $"{seconds / 3600:0.#} h",
        _ => $"{seconds / 86400:0.#} d",
    };

    /// <summary>One line of the Disk Usage grid (#12096, #12097): the WAL archiver, its backlog, or a directory or tablespace PostgreSQL itself uses.</summary>
    internal sealed class DiskUsageRow
    {
        public string Item { get; init; } = "";
        public string Size { get; init; } = "";
        public long? SizeBytes { get; init; }
        public long? Files { get; init; }
        /// <summary>What the figure means, or why there is none. An unreadable part says so and is never drawn as zero.</summary>
        public string Detail { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        public DateTime CaptureTimeUtc { get; init; }
    }

    /// <summary>The newest stored snapshot of the Disk Usage grid as one line per part. <paramref name="rows"/> is oldest first, as the reader returns it; the oldest row is the baseline of the pg_wal growth.</summary>
    internal static List<DiskUsageRow> DiskUsage(IReadOnlyList<DarlingPgDiskUsageReader.PgDiskUsageRow> rows)
    {
        if (rows.Count == 0)
        {
            return new List<DiskUsageRow>();
        }

        var newest = rows[^1];
        var oldest = rows[0];
        var list = new List<DiskUsageRow>();

        DiskUsageRow Line(string item, long? bytes, long? files, string detail) => new()
        {
            Item = item,
            SizeBytes = bytes,
            Size = bytes is long b ? Bytes(b) : "",
            Files = files,
            Detail = detail,
            CaptureTime = SnapshotTime(newest.CapturedAt),
            CaptureTimeUtc = newest.CapturedAt,
        };

        const string Unreadable = "Not readable by the monitoring login, or the server is older than PostgreSQL 12 for this part. It is unknown, not zero. GRANT pg_monitor TO <login> opens it.";

        if (!DarlingPgDiskUsageReader.ArchivingOn(newest.ArchiveMode))
        {
            list.Add(Line("WAL archiver", null, null, "archive_mode is off, so this server does not archive WAL. A choice, not a failing archiver."));
        }
        else
        {
            var failing = newest.LastFailedTime is { } failed && (newest.LastArchivedTime is not { } archived || failed > archived);
            list.Add(Line("WAL archiver", null, null,
                $"{newest.ArchivedCount:N0} archived, {newest.FailedCount:N0} failed since the statistics reset"
                + (failing ? $". Failing now: the last failure ({newest.LastFailedWal}) is newer than the last success." : ".")));
            list.Add(Line("Archive backlog (.ready files)", null,
                newest.ArchiveStatusReadable == true ? newest.ArchiveReadyFiles : null,
                newest.ArchiveStatusReadable == true && newest.ArchiveReadyFiles is not null
                    ? "WAL segments waiting for archive_command. A healthy archiver keeps this near zero."
                    : Unreadable));
        }

        string Growth() => ReferenceEquals(oldest, newest) || oldest.WalDirBytes is not long before || newest.WalDirBytes is not long after
            ? ""
            : after >= before ? $" Grew by {Bytes(after - before)} over the window." : $" Shrank by {Bytes(before - after)} over the window.";
        list.Add(Line("pg_wal directory",
            newest.WalReadable == true ? newest.WalDirBytes : null,
            newest.WalReadable == true ? newest.WalDirFiles : null,
            newest.WalReadable == true && newest.WalDirBytes is not null ? "A failing archive_command piles WAL up here." + Growth() : Unreadable));
        list.Add(Line("Temp files (default tablespace)",
            newest.TempReadable == true ? newest.TempDirBytes : null,
            newest.TempReadable == true ? newest.TempDirFiles : null,
            newest.TempReadable == true && newest.TempDirBytes is not null ? "pgsql_tmp of the default tablespace." : Unreadable));
        if (newest.LoggingCollector == false)
        {
            list.Add(Line("Log directory", null, null, "logging_collector is off, so there is no log directory to size."));
        }
        else
        {
            list.Add(Line("Log directory",
                newest.LogReadable == true ? newest.LogDirBytes : null,
                newest.LogReadable == true ? newest.LogDirFiles : null,
                newest.LogReadable == true && newest.LogDirBytes is not null ? "The server log directory." : Unreadable));
        }

        /* #12190: an array with only the base-backup element is a failed or denied sizing, shown as before the element existed. */
        if (newest.TablespacesReadable == true && PgBaseBackupSeen.HasTablespaces(newest.Tablespaces))
        {
            using var json = System.Text.Json.JsonDocument.Parse(newest.Tablespaces!);
            foreach (var item in json.RootElement.EnumerateArray())
            {
                /* #12190: the base-backup element shares this array and has no name, so it is not a tablespace. */
                if (!item.TryGetProperty("name", out _))
                {
                    continue;
                }

                list.Add(Line("Tablespace " + item.GetProperty("name").GetString(), item.GetProperty("bytes").GetInt64(), null,
                    newest.TablespaceMeasuredAt is { } measured
                        ? "Size of the tablespace, measured hourly (last " + measured.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC)."
                        : "Size of the tablespace, measured hourly."));
            }
        }
        else
        {
            list.Add(Line("Tablespaces", null, null, "Not readable by the monitoring login. GRANT pg_read_all_stats TO <login> opens it (pg_monitor includes it)."));
        }

        return list;
    }

    /// <summary>One facet of the Plan-capture readiness grid: the check's answer as words, with the time it was last observed.</summary>
    internal sealed class PlanCaptureRow
    {
        /// <summary>#7410: the plain label for the step ("Auto_explain loaded at server start"), not the raw facet name.</summary>
        public string Facet { get; init; } = "";
        /// <summary>The facet's raw name (<c>library_loaded</c>), shown in the Facet cell's tooltip.</summary>
        public string FacetName { get; init; } = "";
        /// <summary>The Facet cell's tooltip: the whole label, which the cell can cut, then the raw name.</summary>
        public string FacetTip => $"{Facet} ({FacetName})";
        /* Words, not a checkbox or a bare bool: "False" beside a remedy sentence reads as a failure rather than as a
           step not yet taken. */
        public string Satisfied { get; init; } = "";
        /// <summary>A "no" to act on. auto_explain never appears in pg_available_extensions, so its "no" is not one.</summary>
        public bool IsUnready => Satisfied == "no" && FacetName != "extension_available";
        public string Observed { get; init; } = "";
        public string Detail { get; init; } = "";
        public string CaptureTime { get; init; } = "";
        /// <summary>The UTC instant <see cref="CaptureTime"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CaptureTimeUtc { get; init; }
    }

    internal static PlanCaptureRow PlanCapture(DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow row) => new()
    {
        Facet = ViewerServerTab.PlanCaptureFacetLabel(row.Facet, capitalize: true),
        FacetName = row.Facet,
        /* #8912: an engine limit (plan_attribution on Aurora before PostgreSQL 14, log_capture on Azure) reads "engine limit", not "no": there is no step to take. From 14 the row reads "no" and its detail names the step (#12048). */
        Satisfied = row.IsSatisfied ? "yes" : row.IsEngineLimit ? "engine limit" : row.Facet == "extension_available" ? "not applicable" : "no",
        Observed = row.Observed ?? "(not reported)",
        Detail = row.Detail ?? string.Empty,
        CaptureTime = SnapshotTime(row.CaptureTime),
        CaptureTimeUtc = row.CaptureTime,
    };

    /// <summary>
    /// One row of the OS CPU and disk grid (#6225). The store's CPU figures are doubles with the float noise of a sum of
    /// per-statement deltas (<c>130.67499999999</c>), and its disk figures are bare byte counts; the grid bound the reader's
    /// record directly and printed both as they came. The ms columns are rounded to one place like every other ms column of
    /// the tab, the byte columns are sizes like every other byte column, and the size columns sort by the byte count.
    /// </summary>
    internal sealed class KernelStatRow
    {
        public string DatabaseName { get; init; } = "";
        public long QueryId { get; init; }
        /// <summary>#7428: what the Query ID cell shows: "no statement" for 0, else the id. The column sorts by <see cref="QueryId"/>, the number.</summary>
        public string QueryIdText { get; init; } = "";
        /// <summary>#7428: the captured statement text for the Statement column, or "(statement text not captured yet)" until the hourly capture reaches the id. Empty for 0, which names no statement. Derived, so it is not the reader's QueryText column.</summary>
        public string StatementText { get; init; } = "";
        /// <summary>The figures are null when the counters are older than the range (#14334): an empty cell or the dash, not 0.</summary>
        public double? TotalCpuMs { get; init; }
        public double? ExecUserTimeMs { get; init; }
        public double? ExecSystemTimeMs { get; init; }
        public string ExecReadBytes { get; init; } = "";
        public string ExecWriteBytes { get; init; } = "";
        public long? MajorFaults { get; init; }
        public bool CounterReset { get; init; }
        public string CounterResetText => CounterReset ? "Yes" : "No";
        /// <summary>The number <see cref="ExecReadBytes"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash.</summary>
        public long? ExecReadBytesSort { get; init; }
        /// <summary>The number <see cref="ExecWriteBytes"/> is formatted from (#6104). The column sorts by it, not by that text; null where the cell shows the not-applicable dash.</summary>
        public long? ExecWriteBytesSort { get; init; }
    }

    internal static KernelStatRow KernelStat(DarlingPgKernelStatsReader.PgKernelStatRow row) => new()
    {
        DatabaseName = row.DatabaseName ?? "",
        QueryId = row.QueryId,
        QueryIdText = QueryIdText(row.QueryId),
        StatementText = row.QueryId == 0 ? "" : row.QueryText ?? "(statement text not captured yet)",
        TotalCpuMs = row.TotalCpuMs is { } total ? Math.Round(total, 1) : null,
        ExecUserTimeMs = row.ExecUserTimeMs is { } user ? Math.Round(user, 1) : null,
        ExecSystemTimeMs = row.ExecSystemTimeMs is { } system ? Math.Round(system, 1) : null,
        ExecReadBytes = Bytes(row.ExecReadBytes ?? NotApplicable),
        ExecWriteBytes = Bytes(row.ExecWriteBytes ?? NotApplicable),
        MajorFaults = row.MajorFaults,
        CounterReset = row.CounterReset,
        ExecReadBytesSort = Raw(row.ExecReadBytes ?? NotApplicable),
        ExecWriteBytesSort = Raw(row.ExecWriteBytes ?? NotApplicable),
    };

    /// <summary>One row of the captured-plans grid (#6225): the reader's record with its duration doubles rounded to one place like the tab's other ms columns.</summary>
    internal sealed class CapturedPlanRow
    {
        public long QueryId { get; init; }
        /// <summary>#7428: what the Query ID cell shows: "no statement" for 0, else the id. The column sorts by <see cref="QueryId"/>, the number.</summary>
        public string QueryIdText { get; init; } = "";
        /// <summary>#7428: the captured statement text for the Statement column, or "(statement text not captured yet)" until the hourly capture reaches the id. Empty for 0, which names no statement. Derived, so it is not the reader's QueryText column.</summary>
        public string StatementText { get; init; } = "";
        public string TopNodeType { get; init; } = "";
        public int NodeCount { get; init; }
        /// <summary>The three durations are null for a shape no execution measured (an estimated plan, #12364): the grid shows an empty cell, not 0.</summary>
        public double? TotalDurationMs { get; init; }
        public double? MaxDurationMs { get; init; }
        public double? AvgDurationMs { get; init; }
        public long Captures { get; init; }
        public string PlanJson { get; init; } = "";
        /// <summary>#12275 part 3: the plan hash, which tells two plan shapes of one query id apart for the compare menu. Empty when the row has none.</summary>
        public string PlanHash { get; init; } = "";
        /// <summary>#12275 part 3: when the shape was first and last captured in the window, which put the older plan on side A of a compare.</summary>
        public DateTime FirstSeen { get; init; }
        public DateTime LastSeen { get; init; }
        /// <summary>#12352: the duration_ms of the capture <see cref="PlanJson"/> comes from, null when it stored none. The compare window passes it on, because auto_explain JSON has no Execution Time for the JIT share rule to divide by.</summary>
        public double? LatestDurationMs { get; init; }
        /// <summary>#12361: <c>auto_explain</c> or <c>generic</c>, as the store holds it.</summary>
        public string PlanSource { get; init; } = PgPlanCaptureSource.AutoExplain;
        /// <summary>#12361: the plan is an estimate from EXPLAIN (GENERIC_PLAN): no actual rows, timings or buffers, and no duration. The grid, the plan tree and the compare label it.</summary>
        public bool IsEstimated => PlanSource == PgPlanCaptureSource.Generic;
        /// <summary>#12361: the grid's Source column, "Estimated" beside a generic plan and "Actual" beside one the server ran.</summary>
        public string PlanSourceText => IsEstimated ? "Estimated" : "Actual";
    }

    internal static CapturedPlanRow CapturedPlan(DarlingPgPlanCaptureReader.PgPlanCaptureRow row) => new()
    {
        QueryId = row.QueryId,
        QueryIdText = QueryIdText(row.QueryId),
        StatementText = row.QueryId == 0 ? "" : row.QueryText ?? "(statement text not captured yet)",
        TopNodeType = row.TopNodeType ?? "",
        NodeCount = row.NodeCount,
        TotalDurationMs = row.TotalDurationMs is { } total ? Math.Round(total, 1) : null,
        MaxDurationMs = row.MaxDurationMs is { } max ? Math.Round(max, 1) : null,
        AvgDurationMs = row.AvgDurationMs is { } avg ? Math.Round(avg, 1) : null,
        Captures = row.Captures,
        PlanJson = row.PlanJson ?? "",
        PlanHash = row.PlanHash ?? "",
        FirstSeen = row.FirstSeen,
        LastSeen = row.LastSeen,
        LatestDurationMs = row.LatestDurationMs,
        PlanSource = row.PlanSource,
    };
}
