/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Line-by-line classifier for an existing <c>postgresql.conf</c> (#4215): which lines the v1-v15 appenders wrote
/// (OURS) and which an operator added (HAND-EDIT), so a later rewrite can move hand edits below the new
/// <c>include</c> line. Pure and read-only.
/// <para>A line counts as ours only if it survives both tests: it rebuilds byte-for-byte from that block
/// version's builder, and it is in a form the builder produces. Misclassifying a hand edit as ours would let the
/// rewrite delete an operator's setting, while the reverse mistake only moves an untouched line. So every case
/// not yet provable returns <see cref="ConfLineClassification.Unclassified"/>, which callers treat as
/// <see cref="ConfLineClassification.HandEdit"/>. <see cref="CoveredMarkers"/> lists the covered block versions.</para>
/// <para>v1 stays uncovered here because its <c>port</c> line depends on the configured port, which the
/// conf text alone does not give. v2, v3, v5, v7, v8 and v12 are RAM- or disk-derived. v8 and v12 stamp their
/// inputs into the block. v2, v3, v5 and v7 classify by exact formula-image membership over every generation that
/// wrote the block (#4215), and only for generations reachable from the block's introduction commit.</para>
/// <para>A store older than v9-v15 has no lines for those keys, so there is nothing to misclassify. Migration
/// rule 2 (value on the last service line) only fires for a key already classified OURS.</para>
/// </summary>
internal static class ManagedConfMigration
{
    /// <summary>How one physical line of <c>postgresql.conf</c> was classified.</summary>
    internal enum ConfLineClassification
    {
        /// <summary>Written by a covered block's builder, unedited. Safe to drop once the block's value is
        /// carried into the new managed file (design rule 2).</summary>
        Ours,

        /// <summary>Failed the rebuild test, the form test, or sits outside every managed block. Stays
        /// exactly where it is UNLESS it is the currently-effective assignment (the last one anywhere in
        /// the file) of a key the managed file will own — that one line moves, verbatim, below the new
        /// include line, under a comment (design rule 3).</summary>
        HandEdit,

        /// <summary>Inside a block version this classifier does not cover yet, or is itself an uncovered
        /// marker line. MUST be treated as a hand edit by every caller until coverage is added — see the
        /// class doc comment for why the unproven direction is never "ours".</summary>
        Unclassified,
    }

    /// <summary>Why a line classified as <see cref="ConfLineClassification.HandEdit"/>, for logging and for
    /// tests that need to tell the three routes apart.</summary>
    internal enum HandEditReason
    {
        /// <summary>Not a hand edit — only set on <see cref="ConfLineClassification.Ours"/> and
        /// <see cref="ConfLineClassification.Unclassified"/> lines.</summary>
        None,

        /// <summary>Inside a covered block, in the right form, but a value that block's builder could not
        /// have produced from what it derives from (the design's rebuild test).</summary>
        RebuildMismatch,

        /// <summary>Inside a covered block, but written in a form that block's builder never emits — for
        /// example a unit or quoting the builder does not use, whatever the value means.</summary>
        FormMismatch,

        /// <summary>Not inside any managed block at all: an operator line added between, before, or after
        /// the appended blocks.</summary>
        OutsideBlock,
    }

    /// <summary>One line's verdict. <see cref="Text"/> is the raw line without its terminator (a trailing <c>\r</c>
    /// is stripped before every comparison, as <see cref="DarlingManagedPostgres.FindHardwareSizingBlockEnd"/> does).
    /// <see cref="Note"/> is set only for a v2/v3 line classified <see cref="ConfLineClassification.Ours"/> by the
    /// formula-image test, so the caller can log how an operator who set the same value by hand overrides it.</summary>
    internal readonly record struct ClassifiedConfLine(
        int LineNumber,
        string Text,
        ConfLineClassification Classification,
        string? BlockMarker,
        string? Key,
        HandEditReason Reason,
        string? Note = null);

    /// <summary>The markers whose blocks this classifier can rule OURS on, in file-append order. Every
    /// marker in <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/> is covered, including
    /// v5 and v7.</summary>
    internal static readonly string[] CoveredMarkers =
    [
        DarlingManagedPostgres.ConfMarker,
        DarlingManagedPostgres.ConfMarkerV2,
        DarlingManagedPostgres.ConfMarkerV3,
        DarlingManagedPostgres.ConfMarkerV4,
        DarlingManagedPostgres.ConfMarkerV5,
        DarlingManagedPostgres.ConfMarkerV6,
        DarlingManagedPostgres.ConfMarkerV7,
        DarlingManagedPostgres.ConfMarkerV8,
        DarlingManagedPostgres.ConfMarkerV9,
        DarlingManagedPostgres.ConfMarkerV10,
        DarlingManagedPostgres.ConfMarkerV11,
        DarlingManagedPostgres.ConfMarkerV12,
        DarlingManagedPostgres.ConfMarkerV13,
        DarlingManagedPostgres.ConfMarkerV14,
        DarlingManagedPostgres.ConfMarkerV15,
        DarlingManagedPostgres.ConfMarkerV16,
        DarlingManagedPostgres.ConfMarkerV17,
        DarlingManagedPostgres.ConfMarkerV18,
    ];

    /// <summary>
    /// Classifies every line of <paramref name="conf"/> with no configured port, so v1's <c>port</c> line is always
    /// <see cref="ConfLineClassification.Unclassified"/>.
    /// </summary>
    internal static IReadOnlyList<ClassifiedConfLine> ClassifyLines(string conf)
        => ClassifyLines(conf, configuredPort: null);

    /// <summary>
    /// Classifies every line of <paramref name="conf"/>. Pure: the same inputs always give the same result.
    /// <para><paramref name="configuredPort"/> (#4336) lets v1's <c>port</c> line rebuild. Null leaves it
    /// <see cref="ConfLineClassification.Unclassified"/>. A wrong port is a hand edit, never ours.</para>
    /// </summary>
    internal static IReadOnlyList<ClassifiedConfLine> ClassifyLines(string conf, int? configuredPort)
    {
        var result = new List<ClassifiedConfLine>();
        if (string.IsNullOrEmpty(conf))
        {
            return result;
        }

        var rawLines = conf.Split('\n');
        var coveredSpans = FindCoveredSpans(conf, rawLines);
        var uncoveredMarkerLines = FindUncoveredMarkerLines(conf);
        var assignments = IndexAssignmentsByLine(conf);

        for (var i = 0; i < rawLines.Length; i++)
        {
            var lineNumber = i + 1;
            var text = TrimTrailingCarriageReturn(rawLines[i]);

            if (TryFindSpan(coveredSpans, lineNumber, out var span))
            {
                result.Add(ClassifyCoveredLine(lineNumber, text, span, assignments, rawLines, configuredPort));
                continue;
            }

            if (uncoveredMarkerLines.Contains(lineNumber) || IsInsideAnyManagedSpan(conf, lineNumber))
            {
                result.Add(new ClassifiedConfLine(lineNumber, text, ConfLineClassification.Unclassified, BlockMarker: null, Key: null, HandEditReason.None));
                continue;
            }

            result.Add(new ClassifiedConfLine(lineNumber, text, ConfLineClassification.HandEdit, BlockMarker: null, Key: null, HandEditReason.OutsideBlock));
        }

        return result;
    }

    private static ClassifiedConfLine ClassifyCoveredLine(
        int lineNumber,
        string text,
        (int StartLine, int EndLine, string Marker) span,
        Dictionary<int, (string Key, string Value)> assignments,
        string[] rawLines,
        int? configuredPort)
    {
        if (string.Equals(text, span.Marker, StringComparison.Ordinal))
        {
            return new ClassifiedConfLine(lineNumber, text, ConfLineClassification.Ours, span.Marker, Key: null, HandEditReason.None);
        }

        if (!assignments.TryGetValue(lineNumber, out var assignment))
        {
            /* A comment or blank line inside a covered block's span. No covered builder emits one, so this
               is a hand edit spliced in without its own blank-line terminator (the #4207 edge case
               FindHardwareSizingBlockEnd's own doc comment names) — UNLESS it is v8's fingerprint or v12's
               stamp comment line, which the rebuild helpers below read directly out of the block's own text. */
            if (span.Marker == DarlingManagedPostgres.ConfMarkerV8 && text.StartsWith(DarlingManagedPostgres.ConfHardwareFingerprintPrefix, StringComparison.Ordinal))
            {
                return new ClassifiedConfLine(lineNumber, text, ConfLineClassification.Ours, span.Marker, Key: null, HandEditReason.None);
            }

            if (span.Marker == DarlingManagedPostgres.ConfMarkerV12 &&
                (text.StartsWith(DarlingManagedPostgres.ConfWalSizingStampPrefix, StringComparison.Ordinal) || text.StartsWith("# derived from ", StringComparison.Ordinal)))
            {
                return new ClassifiedConfLine(lineNumber, text, ConfLineClassification.Ours, span.Marker, Key: null, HandEditReason.None);
            }

            return new ClassifiedConfLine(lineNumber, text, ConfLineClassification.HandEdit, span.Marker, Key: null, HandEditReason.FormMismatch);
        }

        var (key, value) = assignment;

        if (span.Marker == DarlingManagedPostgres.ConfMarker &&
            string.Equals(key, "port", StringComparison.OrdinalIgnoreCase) && configuredPort is null)
        {
            /* No port to rebuild against — not guessable, and not a hand edit either, since every managed
               store carries this line. See ClassifyV1Line's doc comment. */
            return new ClassifiedConfLine(lineNumber, text, ConfLineClassification.Unclassified, span.Marker, key, HandEditReason.None);
        }

        if (span.Marker == DarlingManagedPostgres.ConfMarkerV2)
        {
            var (v2IsOurs, v2Reason) = ClassifyV2Line(key, text, span, assignments);
            return new ClassifiedConfLine(
                lineNumber, text, v2IsOurs ? ConfLineClassification.Ours : ConfLineClassification.HandEdit, span.Marker, key,
                v2IsOurs ? HandEditReason.None : v2Reason,
                v2IsOurs ? FormattableString.Invariant($"legacy v2 {key}={value}: classified as product-derived (formula image); if you set this by hand, re-apply it with ALTER SYSTEM") : null);
        }

        if (span.Marker == DarlingManagedPostgres.ConfMarkerV3)
        {
            var (v3IsOurs, v3Reason) = ClassifyV3Line(key, value);
            return new ClassifiedConfLine(
                lineNumber, text, v3IsOurs ? ConfLineClassification.Ours : ConfLineClassification.HandEdit, span.Marker, key,
                v3IsOurs ? HandEditReason.None : v3Reason,
                v3IsOurs ? FormattableString.Invariant($"legacy v3 {key}={value}: classified as product-derived (formula image); if you set this by hand, re-apply it with ALTER SYSTEM") : null);
        }

        if (span.Marker == DarlingManagedPostgres.ConfMarkerV5)
        {
            var (v5IsOurs, v5Reason) = ClassifyV5Line(key, value);
            return new ClassifiedConfLine(
                lineNumber, text, v5IsOurs ? ConfLineClassification.Ours : ConfLineClassification.HandEdit, span.Marker, key,
                v5IsOurs ? HandEditReason.None : v5Reason,
                v5IsOurs ? FormattableString.Invariant($"legacy v5 {key}={value}: classified as product-derived (formula image); if you set this by hand, re-apply it with ALTER SYSTEM") : null);
        }

        if (span.Marker == DarlingManagedPostgres.ConfMarkerV7)
        {
            var (v7IsOurs, v7Reason) = ClassifyV7Line(key, value);
            return new ClassifiedConfLine(
                lineNumber, text, v7IsOurs ? ConfLineClassification.Ours : ConfLineClassification.HandEdit, span.Marker, key,
                v7IsOurs ? HandEditReason.None : v7Reason,
                v7IsOurs ? FormattableString.Invariant($"legacy v7 {key}={value}: classified as product-derived (formula image); if you set this by hand, re-apply it with ALTER SYSTEM") : null);
        }

        var (isOurs, reason) = span.Marker switch
        {
            _ when span.Marker == DarlingManagedPostgres.ConfMarker => ClassifyV1Line(key, text, configuredPort),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV4 => ClassifyV4Line(key, text),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV6 => ClassifyV6Line(key, text),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV8 => ClassifyV8Line(key, text, span, rawLines, assignments),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV9 => ClassifyFixedLine(
                key, text, "timezone", "timezone = 'UTC'"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV10 => ClassifyFixedLine(
                key, text, "lc_messages", "lc_messages = 'C'"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV11 => ClassifyFixedLine(
                key, text, PerformanceMonitor.Darling.Storage.StoreSelfMetrics.JobExecutionLoggingSetting,
                PerformanceMonitor.Darling.Storage.StoreSelfMetrics.JobExecutionLoggingSetting + " = on"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV12 => ClassifyV12Line(key, text, span, rawLines),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV13 => ClassifyV13Line(key, value, text),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV14 => ClassifyFixedLine(
                key, text, DarlingManagedPostgres.MaintenanceWorkMemSetting,
                FormattableString.Invariant($"maintenance_work_mem = {DarlingManagedPostgres.MaintenanceWorkMemCapMb}MB")),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV15 => ClassifyFixedLine(
                key, text, "wal_compression", "wal_compression = lz4"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV16 => ClassifyFixedLine(
                key, text, "checkpoint_timeout", "checkpoint_timeout = 15min"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV17 => ClassifyFixedLine(
                key, text, "log_line_prefix", "log_line_prefix = '%m [%p] %a '"),
            _ when span.Marker == DarlingManagedPostgres.ConfMarkerV18 => ClassifyV18Line(key, value, text),
            _ => (false, HandEditReason.FormMismatch),
        };

        return new ClassifiedConfLine(
            lineNumber, text, isOurs ? ConfLineClassification.Ours : ConfLineClassification.HandEdit, span.Marker, key, isOurs ? HandEditReason.None : reason);
    }

    /// <summary>
    /// v1's block (<see cref="DarlingManagedPostgres.BuildConfAppend"/>, #1681/#3175, #4336): fixed lines plus a
    /// <c>port</c> line that depends on <paramref name="configuredPort"/>. With it null the port line is
    /// <see cref="ConfLineClassification.Unclassified"/> (every managed store has one, we just were not told its value).
    /// With a port, a matching line is ours and a different port is a hand edit.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV1Line(string key, string text, int? configuredPort)
    {
        if (string.Equals(key, "port", StringComparison.OrdinalIgnoreCase))
        {
            if (configuredPort is not { } port)
            {
                return (false, HandEditReason.None); /* caller maps this to Unclassified, see below */
            }

            return ClassifyFixedLine(key, text, "port", FormattableString.Invariant($"port = {port}"));
        }

        if (string.Equals(key, DarlingManagedPostgres.PreloadSetting, StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(key, text, DarlingManagedPostgres.PreloadSetting, DarlingManagedPostgres.PreloadSetting + " = 'timescaledb'");
        }

        if (string.Equals(key, "listen_addresses", StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(key, text, "listen_addresses", "listen_addresses = '127.0.0.1'");
        }

        return ClassifyFixedLine(key, text, "default_toast_compression", "default_toast_compression = lz4");
    }

    /// <summary>
    /// v2's block (worker sizing, #2845, #4336): the image is over hypertable counts, not RAM.
    /// <c>timescaledb.max_background_workers = N</c> is ours only if N is an integer &gt;= 2 read from the same block.
    /// <c>max_worker_processes = M</c> is ours only if M == N + 11 (<see cref="DarlingManagedPostgres.DeriveWorkerSettings"/>)
    /// and read from the same block. Anything else, including a unit suffix or different spacing, is a hand edit.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV2Line(
        string key, string text, (int StartLine, int EndLine, string Marker) span, Dictionary<int, (string Key, string Value)> assignments)
    {
        if (!TryFindAssignmentValue(span, assignments, "timescaledb.max_background_workers", out var backgroundWorkersText) ||
            !int.TryParse(backgroundWorkersText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var backgroundWorkers) ||
            backgroundWorkers < 2)
        {
            return (false, HandEditReason.RebuildMismatch);
        }

        if (!TryFindAssignmentValue(span, assignments, "max_worker_processes", out var workerProcessesText) ||
            !int.TryParse(workerProcessesText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var workerProcesses) ||
            workerProcesses != backgroundWorkers + 11)
        {
            return (false, HandEditReason.RebuildMismatch);
        }

        /* No further formula check: M == N + 11 above IS the 3 + N + 8 rebuild for every N >= 2 (the floor
           N = hypertables + 2 is any N >= 2). v2 only ever wrote the floor, in every release (the RAM-bounded
           sizing lives in the v8 block), so nothing here changed with #5633 item 14. */

        if (string.Equals(key, "timescaledb.max_background_workers", StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(
                key, text, "timescaledb.max_background_workers",
                FormattableString.Invariant($"timescaledb.max_background_workers = {backgroundWorkers}"));
        }

        return ClassifyFixedLine(
            key, text, "max_worker_processes",
            FormattableString.Invariant($"max_worker_processes = {workerProcesses}"));
    }

    /// <summary>The value text of the one assignment for <paramref name="key"/> inside <paramref name="span"/>,
    /// read straight from the parsed assignment index rather than re-parsed here — v2's N/M rebuild rule needs
    /// both keys from the SAME block (#4336).</summary>
    private static bool TryFindAssignmentValue(
        (int StartLine, int EndLine, string Marker) span, Dictionary<int, (string Key, string Value)> assignments, string key, out string value)
    {
        for (var lineNumber = span.StartLine; lineNumber < span.EndLine; lineNumber++)
        {
            if (assignments.TryGetValue(lineNumber, out var assignment) &&
                string.Equals(assignment.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                value = assignment.Value;
                return true;
            }
        }

        value = string.Empty;
        return false;
    }

    /// <summary>
    /// v3's block (memory sizing, #4336). A v3 block is never rewritten once appended
    /// (<see cref="DarlingManagedPostgres.EnsureConfAppended"/>), so an older store keeps its generation's values.
    /// The image is the union over every generation's rounding and units, for RAM 1 GiB-1 TiB.
    /// <list type="bullet">
    /// <item><c>ce45eed74</c>: <c>shared_buffers = min(ram/4, 8GB)</c>, <c>effective_cache_size = ram/4*3</c>,
    ///   <c>maintenance_work_mem = min(ram/20, 1GB)</c>, <c>work_mem = clamp(ram/512, 16MB, 64MB)</c>.</item>
    /// <item><c>2b67bedeb</c>: the <c>shared_buffers</c> cap drops to 1 GB.</item>
    /// <item><c>f4c86ffa3</c> (#1777): <c>maintenance_work_mem = min(max(ram/20, 1536MB), ram/4, 2048MB)</c>.</item>
    /// <item><c>e507aa2d1</c> (#3909): that cap becomes <see cref="DarlingManagedPostgres.MaintenanceWorkMemCapMb"/>.</item>
    /// </list>
    /// <c>effective_cache_size</c> and <c>work_mem</c> never changed, so today's formula covers them. <c>shared_buffers</c>
    /// and <c>maintenance_work_mem</c> are tested against both the old and new formula. Membership inverts each
    /// formula's cap/floor shape exactly (see <see cref="IsInSharedBuffersImage"/>,
    /// <see cref="IsInMaintenanceWorkMemImage"/>), it is not a plausibility test.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV3Line(string key, string value)
    {
        if (!TryParseWholeMb(value, out var valueMb))
        {
            return (false, HandEditReason.FormMismatch);
        }

        if (string.Equals(key, "shared_buffers", StringComparison.OrdinalIgnoreCase))
        {
            return IsInSharedBuffersImage(valueMb) ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
        }

        if (string.Equals(key, "effective_cache_size", StringComparison.OrdinalIgnoreCase))
        {
            return IsInEffectiveCacheSizeImage(valueMb) ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
        }

        if (string.Equals(key, "maintenance_work_mem", StringComparison.OrdinalIgnoreCase))
        {
            return IsInMaintenanceWorkMemImage(valueMb) ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
        }

        if (string.Equals(key, "work_mem", StringComparison.OrdinalIgnoreCase))
        {
            return IsInWorkMemImage(valueMb) ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
        }

        return (false, HandEditReason.FormMismatch);
    }

    /// <summary>
    /// v5's block (co-located sizing override, #4336): re-states only <c>shared_buffers</c> and is never rewritten.
    /// A single generation (<c>2b67bedeb</c>) wrote it, so the image is exactly <see cref="IsInMinRamQuarterImage"/>
    /// at the 1 GB cap, never the 8 GB cap that v3 also allows.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV5Line(string key, string value)
    {
        if (!string.Equals(key, "shared_buffers", StringComparison.OrdinalIgnoreCase))
        {
            return (false, HandEditReason.FormMismatch);
        }

        if (!TryParseWholeMb(value, out var valueMb))
        {
            return (false, HandEditReason.FormMismatch);
        }

        return IsInMinRamQuarterImage(valueMb, 1024L) ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
    }

    /// <summary>
    /// v7's block (compression-memory override, <c>f4c86ffa3</c> #1777, #4336): re-states only
    /// <c>maintenance_work_mem</c>, never rewritten. The image excludes the pre-#1777 shape (unlike v3's union).
    /// Two generations wrote it, caps 2048 MB and <see cref="DarlingManagedPostgres.MaintenanceWorkMemCapMb"/>
    /// (#3909), and both are in-image.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV7Line(string key, string value)
    {
        if (!string.Equals(key, "maintenance_work_mem", StringComparison.OrdinalIgnoreCase))
        {
            return (false, HandEditReason.FormMismatch);
        }

        if (!TryParseWholeMb(value, out var valueMb))
        {
            return (false, HandEditReason.FormMismatch);
        }

        var inImage = IsInPostFloorMaintenanceImage(valueMb, 2048L) || IsInPostFloorMaintenanceImage(valueMb, 2047L);
        return inImage ? (true, HandEditReason.None) : (false, HandEditReason.RebuildMismatch);
    }

    /// <summary>The RAM domain every v3 generation's formula was defined over (#4336, per the brief's
    /// "1 GiB-1 TiB" bound), in whole MB — the enumeration bound for the exact-membership tests below.</summary>
    private const long V3MinRamMb = 1024L;
    private const long V3MaxRamMb = 1024L * 1024L;

    /// <summary><c>min(ram/4, capMb)</c>'s image over RAM in [<see cref="V3MinRamMb"/>, <see cref="V3MaxRamMb"/>] MB,
    /// with the integer truncation <see cref="DarlingManagedPostgres.DeriveMemorySettings"/> uses: every whole-MB
    /// value from 256 up to <paramref name="capMb"/>, plus <paramref name="capMb"/> itself.</summary>
    private static bool IsInMinRamQuarterImage(long valueMb, long capMb)
        /* #11613: this used to also demand valueMb == valueMb * 4, which only 0 satisfies, so every value under the cap
           (any host under 4 GB RAM, 511 MB on a 2 GB machine) read as a hand edit. The migration then left the
           product's own v3 and v5 shared_buffers lines in postgresql.conf, and the settings check WARNed that
           nobody-touched store had an override. The range is the whole image, as the summary above says. */
        => valueMb == capMb || (valueMb >= V3MinRamMb / 4 && valueMb <= capMb - 1);

    /// <summary>Whether <paramref name="valueMb"/> is <c>min(ram/4, capMb)</c> for some whole-MB RAM in
    /// [<see cref="V3MinRamMb"/>, <see cref="V3MaxRamMb"/>]. Uncapped, ram/4 hits every integer from V3MinRamMb/4 up
    /// to the cap, so the image is [V3MinRamMb/4, capMb - 1] plus {capMb}.</summary>
    private static bool IsInSharedBuffersImage(long valueMb)
        => IsInMinRamQuarterImage(valueMb, 8192L) || IsInMinRamQuarterImage(valueMb, 1024L);

    /// <summary><c>ram/4*3</c> never changed across any v3 generation — its image over the stated RAM domain is
    /// every multiple of 1 MB from <c>(V3MinRamMb/4)*3</c> to <c>(V3MaxRamMb/4)*3</c> that floor-division by 4
    /// followed by *3 can land on: since ram/4 sweeps every integer as RAM increases 1 MB at a time (see
    /// <see cref="IsInMinRamQuarterImage"/>'s reasoning), *3 sweeps every multiple of 3 in that range.</summary>
    private static bool IsInEffectiveCacheSizeImage(long valueMb)
    {
        if (valueMb % 3 != 0)
        {
            return false;
        }

        var quarter = valueMb / 3;
        return quarter >= V3MinRamMb / 4 && quarter <= V3MaxRamMb / 4;
    }

    /// <summary><c>clamp(ram/512, 16MB, 64MB)</c> never changed across any v3 generation — its image is exactly
    /// the integers 16 through 64 inclusive (ram/512 sweeps every integer in range as RAM increases, same
    /// reasoning as the other ram/N terms, and the domain 1 GiB-1 TiB easily reaches both the 16 and 64 MB
    /// clamp bounds).</summary>
    private static bool IsInWorkMemImage(long valueMb)
        => valueMb is >= 16L and <= 64L;

    /// <summary>The union of every v3 generation's <c>maintenance_work_mem</c> image: the pre-#1777 shape
    /// (<c>min(ram/20, 1GB)</c>, generations <c>ce45eed74</c> and <c>2b67bedeb</c> — identical to each other for
    /// this setting) union the post-#1777 shape (<c>min(max(ram/20, 1536MB), ram/4, capMb)</c> for capMb in
    /// {2048 (<c>f4c86ffa3</c>), 2047 (<c>e507aa2d1</c>, today's <see cref="DarlingManagedPostgres.MaintenanceWorkMemCapMb"/>)}).</summary>
    private static bool IsInMaintenanceWorkMemImage(long valueMb)
        => IsInPreFloorMaintenanceImage(valueMb) ||
           IsInPostFloorMaintenanceImage(valueMb, 2048L) ||
           IsInPostFloorMaintenanceImage(valueMb, 2047L);

    /// <summary><c>min(ram/20, 1GB)</c>'s image: every integer from V3MinRamMb/20 up to 1024 inclusive (ram/20
    /// sweeps every integer as RAM increases by whole-MB steps once ram/20 &gt;= 1, and the 1 GiB floor of the
    /// domain already clears that).</summary>
    private static bool IsInPreFloorMaintenanceImage(long valueMb)
        => valueMb >= V3MinRamMb / 20 && valueMb <= 1024L;

    /// <summary><c>min(max(ram/20, 1536), ram/4, capMb)</c>'s image: exactly 1536 (the floor) or, once ram/20 &gt;= 1536,
    /// every integer from 1536 up to capMb. ram/4 never binds first for ram &gt; 0 inside the domain.</summary>
    private static bool IsInPostFloorMaintenanceImage(long valueMb, long capMb)
        => valueMb == 1536L || (valueMb >= 1536L && valueMb <= capMb);

    /// <summary>Parses a conf value of the whole-MB form <c>&lt;digits&gt;MB</c> that every v3 generation's
    /// builder emits — no other unit form (<c>GB</c>, bare digits meaning kB, a decimal) is one any v3 builder
    /// ever wrote, so any other form fails the form test outright.</summary>
    private static bool TryParseWholeMb(string value, out long mb)
    {
        mb = 0;
        if (!value.EndsWith("MB", StringComparison.Ordinal))
        {
            return false;
        }

        return long.TryParse(value[..^2], NumberStyles.Integer, CultureInfo.InvariantCulture, out mb);
    }

    /// <summary>
    /// v8's block (#2845/#4207): re-runs <see cref="DarlingManagedPostgres.BuildHardwareSizingConfAppend"/> with the RAM and
    /// hypertable count the block's own fingerprint line records, not the host's current inputs, and compares
    /// byte-for-byte. A host resize makes an unedited block stale (<see cref="DarlingManagedPostgres.ShouldAppendHardwareSizing"/>
    /// replaces it), not a hand edit. A missing fingerprint line fails the rebuild outright.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV8Line(
        string key, string text, (int StartLine, int EndLine, string Marker) span, string[] rawLines,
        Dictionary<int, (string Key, string Value)> assignments)
    {
        if (!TryFindFingerprintLine(span, rawLines, DarlingManagedPostgres.ConfHardwareFingerprintPrefix, out var fingerprint) ||
            !TryParseHardwareFingerprint(fingerprint, out var ramMb, out var hypertables))
        {
            return (false, HandEditReason.RebuildMismatch);
        }

        var rebuilt = DarlingManagedPostgres.BuildHardwareSizingConfAppend(ramMb * 1024L * 1024L, hypertables);
        var verdict = ClassifyAgainstRebuiltBlock(key, text, rebuilt);
        if (verdict.IsOurs)
        {
            return verdict;
        }

        /* #5633 item 14 made the worker pair RAM-dependent. A v8 block an earlier release wrote holds the
           legacy PAIR for its recorded hypertable count (N = hypertables + 2, M = 3 + N + 8) and is still ours
           until the every-start heal rewrites it, not a hand edit. The pair is accepted as a PAIR, read from
           the same block, as v2 does: a worker line is ours only when BOTH assignments in the span equal the
           pair some release wrote. A line checked on its own would accept 74 beside 171, which no release
           ever wrote (an operator lowering only the job slots), and drop the operator's edit. */
        var legacyWorkers = DarlingManagedPostgres.DeriveWorkerFloor(hypertables);
        if ((string.Equals(key, "timescaledb.max_background_workers", StringComparison.OrdinalIgnoreCase) ||
             string.Equals(key, "max_worker_processes", StringComparison.OrdinalIgnoreCase)) &&
            TryFindAssignmentValue(span, assignments, "timescaledb.max_background_workers", out var workersText) &&
            TryFindAssignmentValue(span, assignments, "max_worker_processes", out var processesText) &&
            workersText == legacyWorkers.MaxBackgroundWorkers.ToString(CultureInfo.InvariantCulture) &&
            processesText == legacyWorkers.MaxWorkerProcesses.ToString(CultureInfo.InvariantCulture))
        {
            return string.Equals(key, "timescaledb.max_background_workers", StringComparison.OrdinalIgnoreCase)
                ? ClassifyFixedLine(key, text, key, FormattableString.Invariant($"{key} = {legacyWorkers.MaxBackgroundWorkers}"))
                : ClassifyFixedLine(key, text, key, FormattableString.Invariant($"{key} = {legacyWorkers.MaxWorkerProcesses}"));
        }

        return verdict;
    }

    /// <summary>
    /// v12's block (#3802): same recorded-input rule as v8. The stamp line carries the derived outputs
    /// (<c>max_wal_size_mb</c>, <c>min_wal_size_mb</c>, <c>pg_major</c>), so the setting lines rebuild from it without
    /// the raw disk bytes in the human-readable comment line (compared verbatim elsewhere).
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV12Line(
        string key, string text, (int StartLine, int EndLine, string Marker) span, string[] rawLines)
    {
        if (!TryFindFingerprintLine(span, rawLines, DarlingManagedPostgres.ConfWalSizingStampPrefix, out var stamp) ||
            !TryParseWalSizingStamp(stamp, out var maxWalSizeMb, out var minWalSizeMb, out var pgMajor))
        {
            return (false, HandEditReason.RebuildMismatch);
        }

        if (string.Equals(key, "max_wal_size", StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(key, text, "max_wal_size", FormattableString.Invariant($"max_wal_size = {maxWalSizeMb}MB"));
        }

        if (string.Equals(key, "min_wal_size", StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(key, text, "min_wal_size", FormattableString.Invariant($"min_wal_size = {minWalSizeMb}MB"));
        }

        if (!DarlingManagedPostgres.PinsCheckpointCompletionTarget(pgMajor))
        {
            /* The stamp says this major does not get the pin, so a checkpoint_completion_target line inside
               the span cannot be this builder's output at these recorded inputs. */
            return (false, HandEditReason.RebuildMismatch);
        }

        return ClassifyFixedLine(
            key, text, "checkpoint_completion_target",
            "checkpoint_completion_target = " + DarlingManagedPostgres.CheckpointCompletionTargetPin);
    }

    /// <summary>The one line inside <paramref name="span"/> that starts with <paramref name="prefix"/> — v8's
    /// fingerprint or v12's stamp — read straight out of the block's own text rather than re-derived, which
    /// is the whole point of the recorded-inputs rebuild rule (#4336).</summary>
    private static bool TryFindFingerprintLine(
        (int StartLine, int EndLine, string Marker) span, string[] rawLines, string prefix, out string line)
    {
        for (var lineNumber = span.StartLine; lineNumber < span.EndLine; lineNumber++)
        {
            var text = TrimTrailingCarriageReturn(rawLines[lineNumber - 1]);
            if (text.StartsWith(prefix, StringComparison.Ordinal))
            {
                line = text;
                return true;
            }
        }

        line = string.Empty;
        return false;
    }

    /// <summary>Parses <see cref="DarlingManagedPostgres.BuildHardwareFingerprint"/>'s own format,
    /// <c>ram_mb=&lt;N&gt; hypertables=&lt;M&gt;</c>, back into the two inputs it recorded. Anything else fails,
    /// which the caller treats as a rebuild mismatch rather than throwing.</summary>
    private static bool TryParseHardwareFingerprint(string fingerprint, out long ramMb, out int hypertables)
    {
        ramMb = 0;
        hypertables = 0;
        var body = fingerprint[DarlingManagedPostgres.ConfHardwareFingerprintPrefix.Length..];
        var parts = body.Split(' ');
        if (parts.Length != 2 ||
            !parts[0].StartsWith("ram_mb=", StringComparison.Ordinal) ||
            !parts[1].StartsWith("hypertables=", StringComparison.Ordinal))
        {
            return false;
        }

        return long.TryParse(parts[0]["ram_mb=".Length..], NumberStyles.Integer, CultureInfo.InvariantCulture, out ramMb) &&
               int.TryParse(parts[1]["hypertables=".Length..], NumberStyles.Integer, CultureInfo.InvariantCulture, out hypertables);
    }

    /// <summary>Parses <see cref="DarlingManagedPostgres.BuildWalSizingStamp"/>'s own format,
    /// <c>max_wal_size_mb=&lt;N&gt; min_wal_size_mb=&lt;M&gt; pg_major=&lt;P&gt;</c>, back into the three
    /// recorded outputs.</summary>
    private static bool TryParseWalSizingStamp(string stamp, out int maxWalSizeMb, out int minWalSizeMb, out int pgMajor)
    {
        maxWalSizeMb = 0;
        minWalSizeMb = 0;
        pgMajor = 0;
        var body = stamp[DarlingManagedPostgres.ConfWalSizingStampPrefix.Length..];
        var parts = body.Split(' ');
        if (parts.Length != 3 ||
            !parts[0].StartsWith("max_wal_size_mb=", StringComparison.Ordinal) ||
            !parts[1].StartsWith("min_wal_size_mb=", StringComparison.Ordinal) ||
            !parts[2].StartsWith("pg_major=", StringComparison.Ordinal))
        {
            return false;
        }

        return int.TryParse(parts[0]["max_wal_size_mb=".Length..], NumberStyles.Integer, CultureInfo.InvariantCulture, out maxWalSizeMb) &&
               int.TryParse(parts[1]["min_wal_size_mb=".Length..], NumberStyles.Integer, CultureInfo.InvariantCulture, out minWalSizeMb) &&
               int.TryParse(parts[2]["pg_major=".Length..], NumberStyles.Integer, CultureInfo.InvariantCulture, out pgMajor);
    }

    /// <summary>Whether <paramref name="text"/>, keyed by <paramref name="key"/>, is one of the lines the
    /// freshly rebuilt block <paramref name="rebuiltBlock"/> contains — the shared byte-for-byte compare v8's
    /// rebuild test uses once it has re-run the builder at the block's own recorded inputs.</summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyAgainstRebuiltBlock(string key, string text, string rebuiltBlock)
    {
        foreach (var (_, rebuiltKey, _) in DarlingManagedPostgres.ParseConfText(rebuiltBlock))
        {
            if (!string.Equals(rebuiltKey, key, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            foreach (var rebuiltLine in rebuiltBlock.Split('\n'))
            {
                if (rebuiltLine.TrimStart().StartsWith(key, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(rebuiltLine.Trim(), text.Trim(), StringComparison.Ordinal))
                {
                    return (true, HandEditReason.None);
                }
            }

            return (false, HandEditReason.RebuildMismatch);
        }

        return (false, HandEditReason.RebuildMismatch);
    }

    /// <summary>v4's two fixed constants (#4214, BuildWriteThroughputConfAppend): <c>max_connections</c> at
    /// <see cref="DarlingManagedPostgres.TargetMaxConnections"/> and a fixed <c>max_wal_size = 4GB</c>.
    /// Neither depends on host RAM or disk, so both rebuild as plain constants.</summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV4Line(string key, string text)
    {
        if (string.Equals(key, "max_connections", StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyFixedLine(
                key, text, "max_connections",
                FormattableString.Invariant($"max_connections = {DarlingManagedPostgres.TargetMaxConnections}"));
        }

        return ClassifyFixedLine(key, text, "max_wal_size", "max_wal_size = 4GB");
    }

    /// <summary>v6's six fixed log-rotation constants (BuildLogRotationConfAppend) — none derived from host
    /// inputs, so each key rebuilds as a plain constant.</summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV6Line(string key, string text)
        => key.ToUpperInvariant() switch
        {
            "LOGGING_COLLECTOR" => ClassifyFixedLine(key, text, "logging_collector", "logging_collector = on"),
            "LOG_DIRECTORY" => ClassifyFixedLine(key, text, "log_directory", "log_directory = 'log'"),
            "LOG_FILENAME" => ClassifyFixedLine(key, text, "log_filename", "log_filename = 'postgresql-%a.log'"),
            "LOG_ROTATION_AGE" => ClassifyFixedLine(key, text, "log_rotation_age", "log_rotation_age = 1d"),
            "LOG_ROTATION_SIZE" => ClassifyFixedLine(key, text, "log_rotation_size", "log_rotation_size = 0"),
            "LOG_TRUNCATE_ON_ROTATION" => ClassifyFixedLine(
                key, text, "log_truncate_on_rotation", "log_truncate_on_rotation = on"),
            _ => (false, HandEditReason.FormMismatch),
        };

    /// <summary>
    /// v13's two possible keys. <c>pg_stat_statements.track_utility</c> is a fixed constant (<see cref="ClassifyFixedLine"/>).
    /// <c>shared_preload_libraries</c> is a merge (<see cref="DarlingManagedPostgres.MergePreloadLibraries"/>), so only
    /// the form test applies: the value must round-trip through <see cref="DarlingManagedPostgres.ParsePreloadList"/> then
    /// <see cref="DarlingManagedPostgres.FormatPreloadList"/> unchanged. Any other form is a hand edit.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV13Line(string key, string value, string text)
    {
        if (string.Equals(key, DarlingManagedPostgres.PreloadSetting, StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyPreloadLineForm(value, text);
        }

        return ClassifyFixedLine(key, text, DarlingManagedPostgres.StatementStatisticsLibrary + ".track_utility", DarlingManagedPostgres.StatementStatisticsLibrary + ".track_utility = off");
    }

    /// <summary>The form test v13 and v18 share for their merged <c>shared_preload_libraries</c> line: the
    /// value must round-trip through <see cref="DarlingManagedPostgres.ParsePreloadList"/> then
    /// <see cref="DarlingManagedPostgres.FormatPreloadList"/> unchanged, so the line is byte-identical to what
    /// the builder writes for that list.</summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyPreloadLineForm(string value, string text)
    {
        var roundTripped = DarlingManagedPostgres.FormatPreloadList(DarlingManagedPostgres.ParsePreloadList(value));
        var expected = FormattableString.Invariant($"{DarlingManagedPostgres.PreloadSetting} = '{DarlingManagedPostgres.EscapeConfValue(roundTripped)}'");
        return string.Equals(text.Trim(), expected, StringComparison.Ordinal)
            ? (true, HandEditReason.None)
            : (false, HandEditReason.FormMismatch);
    }

    /// <summary>
    /// v18's lines (#5097): the merged preload line takes the v13 form test (<see cref="ClassifyPreloadLineForm"/>),
    /// each <c>auto_explain.*</c> line is a fixed constant (<see cref="ClassifyFixedLine"/>). Any other key is a hand edit.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyV18Line(string key, string value, string text)
    {
        if (string.Equals(key, DarlingManagedPostgres.PreloadSetting, StringComparison.OrdinalIgnoreCase))
        {
            return ClassifyPreloadLineForm(value, text);
        }

        foreach (var (setting, written) in V18FixedLines)
        {
            if (string.Equals(key, DarlingManagedPostgres.AutoExplainLibrary + "." + setting, StringComparison.OrdinalIgnoreCase))
            {
                return ClassifyFixedLine(
                    key, text, DarlingManagedPostgres.AutoExplainLibrary + "." + setting,
                    DarlingManagedPostgres.AutoExplainLibrary + "." + setting + " = " + written);
            }
        }

        return (false, HandEditReason.FormMismatch);
    }

    /// <summary>v18's fixed lines, as the setting name after <c>auto_explain.</c> and the value as written.</summary>
    private static readonly (string Setting, string Written)[] V18FixedLines =
    [
        ("log_min_duration", "10s"),
        ("log_analyze", "off"),
        ("log_format", "json"),
        ("log_nested_statements", "off"),
        ("log_verbose", "on"),
        ("log_settings", "on"),
        ("log_parameter_max_length", "0"),
    ];

    /// <summary>
    /// Rebuild-plus-form test for a key whose block writes exactly one constant line (v14, v15, v13's
    /// <c>track_utility</c>): the key must match and the trimmed line must be byte-identical to the builder's line.
    /// For a constant, <see cref="HandEditReason.RebuildMismatch"/> and <see cref="HandEditReason.FormMismatch"/>
    /// are the same check. The distinction exists for v13's preload line, which shares this helper's key check.
    /// </summary>
    private static (bool IsOurs, HandEditReason Reason) ClassifyFixedLine(string key, string text, string expectedKey, string expectedLine)
    {
        if (!string.Equals(key, expectedKey, StringComparison.OrdinalIgnoreCase))
        {
            return (false, HandEditReason.FormMismatch);
        }

        return string.Equals(text.Trim(), expectedLine, StringComparison.Ordinal)
            ? (true, HandEditReason.None)
            : (false, HandEditReason.RebuildMismatch);
    }

    /// <summary>Every covered marker's [start, end) span in 1-based line numbers (end exclusive) and its marker.
    /// Uses the marker-agnostic walk of <see cref="DarlingManagedPostgres.FindHardwareSizingBlockEnd"/>, so a block's end
    /// means the same everywhere, then converts char offsets to line numbers against <paramref name="rawLines"/>.</summary>
    private static List<(int StartLine, int EndLine, string Marker)> FindCoveredSpans(string conf, string[] rawLines)
    {
        var spans = new List<(int StartLine, int EndLine, string Marker)>();
        foreach (var marker in CoveredMarkers)
        {
            var searchFrom = 0;
            while (true)
            {
                var markerStart = conf.IndexOf(marker, searchFrom, StringComparison.Ordinal);
                if (markerStart < 0)
                {
                    break;
                }

                if (markerStart > 0 && conf[markerStart - 1] != '\n')
                {
                    searchFrom = markerStart + marker.Length;
                    continue;
                }

                var end = DarlingManagedPostgres.FindHardwareSizingBlockEnd(conf, markerStart);
                var startLine = CountNewlinesBefore(conf, markerStart) + 1;
                var endLine = end >= conf.Length ? rawLines.Length + 1 : CountNewlinesBefore(conf, end) + 1;
                spans.Add((startLine, endLine, marker));
                searchFrom = end;
            }
        }

        return spans;
    }

    private static int CountNewlinesBefore(string conf, int offset)
    {
        var count = 0;
        for (var i = 0; i < offset; i++)
        {
            if (conf[i] == '\n')
            {
                count++;
            }
        }

        return count;
    }

    /// <summary>The 1-based line numbers of every UNCOVERED marker's own marker line (v1-v12) — not its
    /// content, which <see cref="IsInsideAnyManagedSpan"/> already reaches through
    /// <see cref="DarlingStoreHostProfile.IsLineInsideManagedBlock"/>'s generic scan over
    /// <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/>.</summary>
    private static HashSet<int> FindUncoveredMarkerLines(string conf)
    {
        var lines = new HashSet<int>();
        foreach (var marker in DarlingManagedPostgres.AllManagedConfMarkers)
        {
            if (Array.IndexOf(CoveredMarkers, marker) >= 0)
            {
                continue;
            }

            var searchFrom = 0;
            while (true)
            {
                var markerStart = conf.IndexOf(marker, searchFrom, StringComparison.Ordinal);
                if (markerStart < 0)
                {
                    break;
                }

                if (markerStart == 0 || conf[markerStart - 1] == '\n')
                {
                    var lineNumber = conf[..markerStart].Split('\n').Length;
                    lines.Add(lineNumber);
                }

                searchFrom = markerStart + marker.Length;
            }
        }

        return lines;
    }

    /// <summary>Whether 1-based <paramref name="lineNumber"/> sits inside SOME managed block, covered or
    /// not — reuses <see cref="DarlingStoreHostProfile.IsLineInsideManagedBlock"/> so "what counts as inside
    /// a block" cannot drift between the host-profile attribution and this migration classifier.</summary>
    private static bool IsInsideAnyManagedSpan(string conf, int lineNumber)
        => DarlingStoreHostProfile.IsLineInsideManagedBlock(conf, lineNumber);

    private static bool TryFindSpan(List<(int StartLine, int EndLine, string Marker)> spans, int lineNumber, out (int StartLine, int EndLine, string Marker) span)
    {
        foreach (var candidate in spans)
        {
            if (lineNumber >= candidate.StartLine && lineNumber < candidate.EndLine)
            {
                span = candidate;
                return true;
            }
        }

        span = default;
        return false;
    }

    /// <summary>Every active assignment's 1-based line, name and value, keyed by line — a thin wrapper over
    /// <see cref="DarlingManagedPostgres.ParseConfText"/> so this class never re-implements the conf lexer
    /// (quoting, escaping, the optional <c>=</c>) that function already gets right.</summary>
    private static Dictionary<int, (string Key, string Value)> IndexAssignmentsByLine(string conf)
    {
        var byLine = new Dictionary<int, (string Key, string Value)>();
        foreach (var (line, key, value) in DarlingManagedPostgres.ParseConfText(conf))
        {
            byLine[line] = (key, value);
        }

        return byLine;
    }

    private static string TrimTrailingCarriageReturn(string line)
        => line.EndsWith('\r') ? line[..^1] : line;

    /// <summary>One key the rewrite either removed (an Ours line) or kept as an operator override, for the
    /// change log the rewrite writes (design rule 3).</summary>
    internal readonly record struct RewriteLogEntry(string Message, string? OverriddenKey);

    /// <summary>The rewritten <c>postgresql.conf</c> text plus its change log (#4336). Never reads
    /// or writes <c>postgresql.auto.conf</c> — that file is the operator's, per design section 4, and this
    /// pure function never touches disk at all.</summary>
    internal readonly record struct RewriteResult(
        string NewConfText,
        IReadOnlyList<RewriteLogEntry> Log,
        IReadOnlySet<string> ExcludedKeys);

    /// <summary>The comment written above every operator line this rewrite moves below the include, so a
    /// reader of the result finds them explained rather than orphaned (design §3 rule 3).</summary>
    internal const string MovedOperatorLinesComment = "# operator settings kept from the previous postgresql.conf (#4215)";

    /// <summary>
    /// Rewrites an existing <c>postgresql.conf</c> (#4336):
    /// <list type="bullet">
    /// <item>Every <see cref="ConfLineClassification.Ours"/> line is removed, so the effective value comes only from
    /// the last service line, never a stale block.</item>
    /// <item>A non-Ours line that assigns a key in <paramref name="managedKeys"/> and is that key's last assignment in
    /// the original file moves verbatim below the include, under <see cref="MovedOperatorLinesComment"/>, in original order.
    /// That keeps the operator line winning once the managed file is included above it.</item>
    /// <item>A non-Ours managed-key line that a later line overrides stays where it is.</item>
    /// <item>Every other non-Ours line (unowned key, comment, blank, stock default) stays byte for byte.</item>
    /// <item>An <c>include</c>, <c>include_if_exists</c> or <c>include_dir</c> line other than the managed file's own,
    /// after the first product marker line, moves below the include like an effective assignment, so it keeps winning over
    /// the managed file. One before the first marker loses to the blocks either way and stays put.</item>
    /// <item>Key ownership is case-insensitive like PostgreSQL's GUC names: <c>Work_Mem = 64MB</c> counts as the
    /// effective <c>work_mem</c> and moves with its casing untouched.</item>
    /// <item>One <see cref="ManagedConfFile.IncludeLine"/> is written after the surviving content and before the moved
    /// lines. An existing un-migrated include is ordinary text, so a fresh one is still appended and a rerun with
    /// markers left is idempotent.</item>
    /// <item>Rule 6: no product marker left and the include already present returns the input unchanged with an empty
    /// log.</item>
    /// </list>
    /// <paramref name="managedValues"/> is the managed file's parsed key/value pairs (<see cref="ManagedConfFile.RenderBody"/>).
    /// It feeds the log line and picks the move candidates. <see cref="ClassifyLines"/> alone decides Ours.
    /// </summary>
    internal static RewriteResult Rewrite(string postgresqlConf, IReadOnlyDictionary<string, string> managedValues, int? configuredPort = null)
    {
        if (HasNoProductMarkers(postgresqlConf) && HasIncludeLine(postgresqlConf))
        {
            /* Rule 6: nothing left to migrate and the include is already there — a genuine no-op. */
            return new RewriteResult(postgresqlConf, Array.Empty<RewriteLogEntry>(), new HashSet<string>(StringComparer.OrdinalIgnoreCase));
        }

        var classified = ClassifyLines(postgresqlConf, configuredPort);
        var normalized = postgresqlConf.Replace("\r\n", "\n", StringComparison.Ordinal);
        var hadTrailingNewline = normalized.EndsWith('\n');
        var rawLines = normalized.Split('\n');
        if (hadTrailingNewline && rawLines.Length > 0 && rawLines[^1].Length == 0)
        {
            rawLines = rawLines[..^1];
        }

        /* Case-insensitive key ownership (#4336): PostgreSQL GUC names are case-insensitive, so
           'Work_Mem = 64MB' owns the same key as 'work_mem'. This maps any casing of an owned key to
           managedValues' own canonical casing, so a moved line's log entry and ExcludedKeys carry the
           canonical name — never whatever casing happened to be on the operator's line. */
        var managedKeys = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var key in managedValues.Keys)
        {
            managedKeys[key] = key;
        }

        var firstProductMarkerLine = FindFirstProductMarkerLine(normalized);

        /* Rule 3's "currently effective" test needs the LAST assignment of each managed key anywhere in the
           ORIGINAL file, Ours or not — an Ours line can be the effective one just as easily as a hand edit,
           and only the line index matters here, not its classification. */
        var lastAssignmentLineByKey = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        foreach (var (line, key, _) in DarlingManagedPostgres.ParseConfText(normalized))
        {
            if (managedKeys.ContainsKey(key))
            {
                lastAssignmentLineByKey[key] = line;
            }
        }

        var kept = new List<string>();
        var movedOperatorLines = new List<string>();
        var log = new List<RewriteLogEntry>();
        var excluded = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        for (var i = 0; i < rawLines.Length; i++)
        {
            var line = classified[i];
            if (line.Classification == ConfLineClassification.Ours)
            {
                if (line.Note is not null)
                {
                    log.Add(new RewriteLogEntry(line.Note, OverriddenKey: null));
                }

                continue; /* dropped: the product's own line, superseded by the managed file's include. */
            }

            /* A pre-existing, un-migrated include of the managed file is ordinary text here — it is outside
               every covered span, so ClassifyLines already called it a HandEdit; drop it so a second run of
               this function does not duplicate the include line (the fresh one below still gets written). */
            if (string.Equals(rawLines[i], ManagedConfFile.IncludeLine, StringComparison.Ordinal))
            {
                continue;
            }

            var lineNumber = i + 1;

            if (IsOperatorIncludeDirective(rawLines[i], out var includeTarget) &&
                firstProductMarkerLine is { } markerLine && lineNumber > markerLine)
            {
                /* #4336: this include won over the blocks by file order before this rewrite touched the
                   file (it was read after them); moving it below the new include, in original relative
                   order with any moved assignment line, keeps it winning over the managed file the same
                   way. An include before the first product marker line is left where TryFindSpan/the loop
                   below already leaves it — it was already losing to the blocks, so nothing changes. */
                movedOperatorLines.Add(rawLines[i]);
                log.Add(new RewriteLogEntry(
                    FormattableString.Invariant($"include '{includeTarget}': operator include after the product settings, moved below the include"),
                    OverriddenKey: null));
                continue;
            }

            if (TryFindEffectiveManagedAssignment(rawLines[i], managedKeys, lastAssignmentLineByKey, lineNumber, out var effectiveKey))
            {
                /* Rule 3: this is the line currently in force for a key the managed file will own. It moves
                   below the include, verbatim, so it keeps winning once the managed file's own copy of that
                   key is included above it. */
                movedOperatorLines.Add(rawLines[i]);
                excluded.Add(effectiveKey);
                var derivedValue = managedValues[effectiveKey];
                var (_, _, operatorValue) = DarlingManagedPostgres.ParseConfText(rawLines[i]).First(a => string.Equals(a.Name, effectiveKey, StringComparison.OrdinalIgnoreCase));
                log.Add(new RewriteLogEntry(
                    FormattableString.Invariant($"{effectiveKey}: derived {derivedValue}, overridden by operator line below the include ({operatorValue}), not applied"),
                    OverriddenKey: effectiveKey));
                continue;
            }

            /* Not Ours, not the effective assignment of an owned key (either an unowned key, or a managed
               key's line that a LATER line already overrides) — stays exactly where it is (rule 3's "a line
               that was already overridden stays where it is and stays overridden"). */
            kept.Add(rawLines[i]);
        }

        var newLines = new List<string>(kept);
        newLines.Add(ManagedConfFile.IncludeLine);
        if (movedOperatorLines.Count > 0)
        {
            newLines.Add(MovedOperatorLinesComment);
            newLines.AddRange(movedOperatorLines);
        }

        var newText = string.Join('\n', newLines) + "\n";
        return new RewriteResult(newText, log, excluded);
    }

    /// <summary>
    /// #4358: every raw line of <paramref name="postgresqlConf"/> after its <see cref="ManagedConfFile.IncludeLine"/>
    /// (found via <see cref="ManagedConfFile.HasManagedInclude"/>/<see cref="DarlingManagedPostgres.ParseConfText"/>, so a
    /// differently quoted include is still found), in original order, unmodified. In an already-migrated cluster that
    /// region is every operator override that was winning, so no re-classification happens.
    /// <para>No working include (a Legacy conf) returns an empty list.</para>
    /// <para>Pure and read-only. Whether the destination cluster accepts a line is the upgrade path's own per-line probe.</para>
    /// </summary>
    internal static IReadOnlyList<string> ExtractOperatorLinesBelowInclude(string postgresqlConf)
    {
        if (!ManagedConfFile.HasManagedInclude(postgresqlConf))
        {
            return Array.Empty<string>();
        }

        var normalized = postgresqlConf.Replace("\r\n", "\n", StringComparison.Ordinal);
        var hadTrailingNewline = normalized.EndsWith('\n');
        var rawLines = normalized.Split('\n');
        if (hadTrailingNewline && rawLines.Length > 0 && rawLines[^1].Length == 0)
        {
            rawLines = rawLines[..^1];
        }

        var includeLineNumber = -1;
        foreach (var (line, name, value) in DarlingManagedPostgres.ParseConfText(normalized))
        {
            if (name.Equals("include", StringComparison.OrdinalIgnoreCase)
                && string.Equals(Path.GetFileName(value), ManagedConfFile.FileName, StringComparison.OrdinalIgnoreCase))
            {
                includeLineNumber = line;
                break;
            }
        }

        if (includeLineNumber < 0)
        {
            /* HasManagedInclude said yes but this loop's own scan disagreed — cannot happen since both read
               the SAME ParseConfText output the same way, but there is no line to return below if it did. */
            return Array.Empty<string>();
        }

        if (includeLineNumber >= rawLines.Length)
        {
            return Array.Empty<string>();
        }

        return rawLines[includeLineNumber..];
    }

    /// <summary>Whether <paramref name="rawLine"/> is the line in force for some key in <paramref name="managedKeys"/>:
    /// it assigns a managed key (case-insensitively, #4336) and <paramref name="lastAssignmentLineByKey"/> says
    /// <paramref name="lineNumber"/> is that key's last assignment. <paramref name="effectiveKey"/> comes back in
    /// <paramref name="managedKeys"/>' own casing. The first managed effective key on the line wins.</summary>
    private static bool TryFindEffectiveManagedAssignment(
        string rawLine,
        Dictionary<string, string> managedKeys,
        Dictionary<string, int> lastAssignmentLineByKey,
        int lineNumber,
        out string effectiveKey)
    {
        foreach (var (_, name, _) in DarlingManagedPostgres.ParseConfText(rawLine))
        {
            if (managedKeys.TryGetValue(name, out var canonicalKey) &&
                lastAssignmentLineByKey.TryGetValue(name, out var lastLine) &&
                lastLine == lineNumber)
            {
                effectiveKey = canonicalKey;
                return true;
            }
        }

        effectiveKey = string.Empty;
        return false;
    }

    /// <summary>Whether <paramref name="rawLine"/> is an <c>include</c>, <c>include_if_exists</c> or <c>include_dir</c>
    /// directive (#4336, the same three <see cref="DarlingManagedPostgres.ReadConfAssignments"/> follows). The unquoted
    /// path comes back in <paramref name="target"/> as <see cref="DarlingManagedPostgres.ParseConfText"/> reads it.</summary>
    private static bool IsOperatorIncludeDirective(string rawLine, out string target)
    {
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(rawLine))
        {
            if (name.Equals("include", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("include_if_exists", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("include_dir", StringComparison.OrdinalIgnoreCase))
            {
                target = value;
                return true;
            }
        }

        target = string.Empty;
        return false;
    }

    /// <summary>The 1-based line number of the FIRST product marker line anywhere in <paramref name="conf"/>
    /// (covered or not — a pending upgrade to a newer version still counts, same as
    /// <see cref="HasNoProductMarkers"/>), or null if none is present at all (#4336; decides which side of
    /// "before/after the blocks" an operator include directive falls on).</summary>
    private static int? FindFirstProductMarkerLine(string conf)
    {
        int? first = null;
        foreach (var marker in DarlingManagedPostgres.AllManagedConfMarkers)
        {
            var searchFrom = 0;
            while (true)
            {
                var markerStart = conf.IndexOf(marker, searchFrom, StringComparison.Ordinal);
                if (markerStart < 0)
                {
                    break;
                }

                if (markerStart == 0 || conf[markerStart - 1] == '\n')
                {
                    var lineNumber = conf[..markerStart].Split('\n').Length;
                    if (first is null || lineNumber < first)
                    {
                        first = lineNumber;
                    }
                }

                searchFrom = markerStart + marker.Length;
            }
        }

        return first;
    }

    /// <summary>Rule 6's cheap marker check: whether ANY managed marker (covered or not — a pending upgrade
    /// to a newer version still counts as "markers left") still appears anywhere in <paramref name="conf"/>.
    /// A file with none has nothing left for this rewrite to do.</summary>
    private static bool HasNoProductMarkers(string conf)
    {
        foreach (var marker in DarlingManagedPostgres.AllManagedConfMarkers)
        {
            if (conf.Contains(marker, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Whether <paramref name="conf"/> already carries the managed-file include line, on some line
    /// of its own (rule 6's other half: no markers left AND already included means nothing to do).</summary>
    private static bool HasIncludeLine(string conf)
    {
        foreach (var rawLine in conf.Split('\n'))
        {
            if (string.Equals(TrimTrailingCarriageReturn(rawLine), ManagedConfFile.IncludeLine, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

}
