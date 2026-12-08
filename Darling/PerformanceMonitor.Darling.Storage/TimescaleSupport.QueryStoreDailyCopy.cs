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
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What one pass of the Query Store corrected daily copy did (#10227).</summary>
public enum QueryStoreDailyCopyOutcome
{
    /// <summary>Nothing to do: no TimescaleDB, a pair missing, the milestone not reached and no marker, or the copy already whole.</summary>
    NotDue = 0,

    /// <summary>The pass copied days and the copy is still going (bounded batches, newest first): the next pass continues.</summary>
    Copying = 1,

    /// <summary>The copy is whole and its marker says so: the legacy hourly's freeze may attach.</summary>
    Done = 2,

    /// <summary>The marker said the copy was whole and the pass copied days the corrected daily had lost.</summary>
    Healed = 3,

    /// <summary>Another session holds the copy's lock: the pass skipped and the next one tries again.</summary>
    Busy = 4,

    /// <summary>The copy cannot run on this store (no materialization, a non-finalized aggregate, DML denied, or a failed batch).
    /// The freeze waits.</summary>
    Refused = 5,
}

/// <summary>The marker of the Query Store corrected daily copy (#10227), one <c>collect.collector_state</c> row (server 0,
/// <see cref="TimescaleSupport.QueryStoreDailyCopyOwner"/>, <see cref="TimescaleSupport.QueryStoreDailyCopyKey"/>).
/// <paramref name="Floor"/> is F, pinned at the first pass and never recomputed: the copied days are below it and every clamp reads
/// it. <paramref name="Low"/> is the lowest day the first copy has reached (it runs newest first, from F down).
/// <paramref name="BatchDays"/> is the days per batch: halved after a batch outruns the copy's budget, down to 1; a marker without it
/// reads as <see cref="TimescaleSupport.QueryStoreDailyCopyBatchDays"/>. <paramref name="Slices"/> is how many slices a 1-day batch
/// is cut into (#10560): doubled after a 1-day batch or slice outruns the copy's budget, up to
/// <see cref="TimescaleSupport.QueryStoreDailyCopyMaxSlices"/>, 1 when absent. <paramref name="SliceDay"/> is the day whose slices are
/// under way and <paramref name="SliceNext"/> the next slice of it, null and 0 between days. <paramref name="SliceMaterialization"/> is
/// the materialization the cursor's slices were written into: a cursor of another materialization, or with none, starts its day again
/// at slice 0. <paramref name="BoundaryRewrite"/> is the heal's boundary day a heal cut changed (or may have changed) whose rewrite from
/// the legacy daily has not committed yet, null when none is owed. <paramref name="BoundaryDigest"/> is that day's digest as the cut
/// that owed it read it before it ran, in the materialization <paramref name="BoundaryMaterialization"/>: a later pass that finds the
/// day with the same digest in the same materialization knows no cut changed it and clears the owed day without a rewrite. An owed day
/// without them (a marker an earlier build wrote) stays owed. <paramref name="HealedMaterialization"/>,
/// <paramref name="HealedFloor"/> and <paramref name="HealedDay"/> are what the last heal check of a done copy compared: the corrected
/// daily's materialization, its oldest bucket after the check, and the UTC day of the check. <paramref name="AnalyzeFrom"/> is the low
/// edge of the copied chunks still to be analyzed once the copy is whole (the chunks of [AnalyzeFrom, F)), null when none is left.
/// <paramref name="AnalyzeCut"/> is the start of the chunk whose own ANALYZE the last pass that worked on that range was cut inside, in
/// the materialization <paramref name="AnalyzeCutMaterialization"/>, null when that pass was not cut inside a chunk. A marker without
/// them, or with another materialization (a rebuilt corrected daily), has no cut recorded. <paramref name="LongDay"/> is the day (#10580)
/// of one server whose 1-day batch outran the copy's budget in the hourly pass: it cannot be cut into smaller slices, so the hourly pass
/// leaves it to the long-batch step (<see cref="TimescaleSupport.RunQueryStoreDailyCopyLongBatchAsync"/>) and the commit that copies it
/// clears it. When <paramref name="SliceDay"/> is the same day (#10649), the long batch is the one slice at <paramref name="SliceNext"/>: a slice
/// of a several-server day that cannot be cut smaller, and its commit clears <paramref name="LongDay"/> while the cursor moves on. A marker
/// without it owes no long batch. <paramref name="LongDayFailures"/> is the count of runs of the long-batch step that
/// failed to copy <paramref name="LongDay"/>, null when none has: it is null wherever <paramref name="LongDay"/> is set to a new day or
/// cleared, and from <see cref="TimescaleSupport.QueryStoreDailyCopyAlertAfter"/> of them the step logs an error. It is a count of its own
/// because the hourly pass that stops at the long day records Copying, which clears the pass failure count. <paramref name="BoundaryRewritten"/> is the
/// heal's boundary day the last commit that wrote it from the legacy daily wrote (#10581). The commit that completes the first copy
/// writes the marker's floor into it when it is null: the copy ran on this build, so no older build's heal cut can have damaged a
/// boundary day and there is nothing to repair. A heal pass facing a done marker without it (a marker an older build wrote) rewrites
/// its boundary day once, so a day an older build damaged (every key kept, smaller sums) is found, and the marker then names it.
/// A marker that carries it never has a moved boundary day rewritten for that reason. <paramref name="NewBoundaryRewrite"/> (#10637) is
/// the second owed day of one pass: when a heal pass owes the moved one-time day in <paramref name="BoundaryRewrite"/> and also cuts, the
/// cut recomputes the new boundary day from the partial source retention left, and this day is owed its rewrite from the legacy daily
/// behind it. <paramref name="NewBoundaryDigest"/> and <paramref name="NewBoundaryMaterialization"/> are its digest as that cut read it
/// before it ran, kept as the first slot keeps them. A pass that finds the first slot free moves it into that slot, so one owed day is
/// worked at a time and the existing owed-day path decides, by the digest, whether the day changed.</summary>
public sealed record QueryStoreDailyCopyMarker(
    DateTime Floor, DateTime LegacyFirst, DateTime Low, string State, int BatchDays = TimescaleSupport.QueryStoreDailyCopyBatchDays,
    string? HealedMaterialization = null, DateTime? HealedFloor = null, DateTime? HealedDay = null, DateTime? AnalyzeFrom = null,
    DateTime? AnalyzeCut = null, string? AnalyzeCutMaterialization = null, int Slices = 1, DateTime? SliceDay = null, int SliceNext = 0,
    string? SliceMaterialization = null, DateTime? BoundaryRewrite = null, string? BoundaryDigest = null, string? BoundaryMaterialization = null,
    DateTime? LongDay = null, DateTime? BoundaryRewritten = null, int? LongDayFailures = null,
    DateTime? NewBoundaryRewrite = null, string? NewBoundaryDigest = null, string? NewBoundaryMaterialization = null)
{
    /// <summary>The marker is written and the creation-time invalidation below F is not cut yet.</summary>
    public const string CutPending = "cut";

    /// <summary>The first copy is under way.</summary>
    public const string Copying = "copying";

    /// <summary>The first copy is whole. Only this state lets the freeze attach.</summary>
    public const string Done = "done";

    private const string Format = "yyyy-MM-dd HH:mm:ss";

    public bool IsDone => string.Equals(State, Done, StringComparison.Ordinal);

    internal string Serialize()
    {
        var value = string.Create(CultureInfo.InvariantCulture,
            $"floor={Floor:yyyy-MM-dd HH:mm:ss};legacy_first={LegacyFirst:yyyy-MM-dd HH:mm:ss};low={Low:yyyy-MM-dd HH:mm:ss};state={State};batch={BatchDays}");
        if (HealedMaterialization is not null && HealedDay is DateTime day)
        {
            value += string.Create(CultureInfo.InvariantCulture,
                $";healed_mat={HealedMaterialization};healed_floor={(HealedFloor is DateTime f ? f.ToString(Format, CultureInfo.InvariantCulture) : string.Empty)};healed_day={day:yyyy-MM-dd HH:mm:ss}");
        }

        if (AnalyzeFrom is DateTime from)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";analyze_from={from:yyyy-MM-dd HH:mm:ss}");
        }

        if (AnalyzeCut is DateTime cut && AnalyzeCutMaterialization is not null)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";analyze_cut={cut:yyyy-MM-dd HH:mm:ss};analyze_cut_mat={AnalyzeCutMaterialization}");
        }

        if (Slices > 1)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";slices={Slices}");
            if (SliceDay is DateTime sliceDay)
            {
                value += string.Create(CultureInfo.InvariantCulture, $";slice_day={sliceDay:yyyy-MM-dd HH:mm:ss};slice_next={SliceNext}");
                if (SliceMaterialization is not null)
                {
                    value += string.Create(CultureInfo.InvariantCulture, $";slice_mat={SliceMaterialization}");
                }
            }
        }

        if (BoundaryRewrite is DateTime owed)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";boundary_rewrite={owed:yyyy-MM-dd HH:mm:ss}");
            if (BoundaryDigest is not null && BoundaryMaterialization is not null)
            {
                value += string.Create(CultureInfo.InvariantCulture, $";boundary_digest={BoundaryDigest};boundary_mat={BoundaryMaterialization}");
            }
        }

        if (LongDay is DateTime longDay)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";long_day={longDay:yyyy-MM-dd HH:mm:ss}");
            if (LongDayFailures is int longFailures)
            {
                value += string.Create(CultureInfo.InvariantCulture, $";long_day_failures={longFailures}");
            }
        }

        if (BoundaryRewritten is DateTime rewritten)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";boundary_done={rewritten:yyyy-MM-dd HH:mm:ss}");
        }

        if (NewBoundaryRewrite is DateTime next)
        {
            value += string.Create(CultureInfo.InvariantCulture, $";new_boundary_rewrite={next:yyyy-MM-dd HH:mm:ss}");
            if (NewBoundaryDigest is not null && NewBoundaryMaterialization is not null)
            {
                value += string.Create(CultureInfo.InvariantCulture, $";new_boundary_digest={NewBoundaryDigest};new_boundary_mat={NewBoundaryMaterialization}");
            }
        }

        return value;
    }

    internal static QueryStoreDailyCopyMarker? Parse(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return null;
        }

        var parts = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var part in value.Split(';'))
        {
            var eq = part.IndexOf('=', StringComparison.Ordinal);
            if (eq > 0)
            {
                parts[part[..eq]] = part[(eq + 1)..];
            }
        }

        if (!parts.TryGetValue("floor", out var floor) || !parts.TryGetValue("legacy_first", out var first)
            || !parts.TryGetValue("low", out var low) || !parts.TryGetValue("state", out var state))
        {
            return null;
        }

        if (!DateTime.TryParseExact(floor, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var f)
            || !DateTime.TryParseExact(first, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var l)
            || !DateTime.TryParseExact(low, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var w))
        {
            return null;
        }

        var batch = parts.TryGetValue("batch", out var b) && int.TryParse(b, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= 1
            ? n
            : TimescaleSupport.QueryStoreDailyCopyBatchDays;
        parts.TryGetValue("healed_mat", out var healedMat);
        DateTime? healedFloor = parts.TryGetValue("healed_floor", out var hf)
            && DateTime.TryParseExact(hf, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var hfv) ? hfv : null;
        DateTime? healedDay = parts.TryGetValue("healed_day", out var hd)
            && DateTime.TryParseExact(hd, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var hdv) ? hdv : null;
        DateTime? analyzeFrom = parts.TryGetValue("analyze_from", out var af)
            && DateTime.TryParseExact(af, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var afv) ? afv : null;
        DateTime? analyzeCut = parts.TryGetValue("analyze_cut", out var ac)
            && DateTime.TryParseExact(ac, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var acv) ? acv : null;
        parts.TryGetValue("analyze_cut_mat", out var cutMat);
        if (analyzeCut is null || string.IsNullOrEmpty(cutMat))
        {
            analyzeCut = null;
            cutMat = null;
        }

        /* #10560: a marker without slices (every marker an older build wrote) reads as whole-day batches. A slice cursor outside the
           split reads as no day under way. Slice 0 of a held day is a cursor too: a step-down to more slices keeps the day it was
           cutting and starts it again at slice 0, because a heal lists only days with no row and would never come back to it. */
        var slices = parts.TryGetValue("slices", out var sl) && int.TryParse(sl, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sn)
            && sn >= 1 && sn <= TimescaleSupport.QueryStoreDailyCopyMaxSlices
            ? sn
            : 1;
        DateTime? sliceDay = parts.TryGetValue("slice_day", out var sd)
            && DateTime.TryParseExact(sd, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var sdv) ? sdv : null;
        var sliceNext = parts.TryGetValue("slice_next", out var sx) && int.TryParse(sx, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sxn) ? sxn : 0;
        parts.TryGetValue("slice_mat", out var sliceMat);
        if (slices == 1 || sliceDay is null || sliceNext < 0 || sliceNext >= slices)
        {
            sliceDay = null;
            sliceNext = 0;
            sliceMat = null;
        }

        DateTime? boundaryRewrite = parts.TryGetValue("boundary_rewrite", out var br)
            && DateTime.TryParseExact(br, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var brv) ? brv : null;
        parts.TryGetValue("boundary_digest", out var boundaryDigest);
        parts.TryGetValue("boundary_mat", out var boundaryMat);
        if (boundaryRewrite is null || string.IsNullOrEmpty(boundaryDigest) || string.IsNullOrEmpty(boundaryMat))
        {
            boundaryDigest = null;
            boundaryMat = null;
        }

        DateTime? longDay = parts.TryGetValue("long_day", out var ld)
            && DateTime.TryParseExact(ld, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var ldv) ? ldv : null;
        int? longDayFailures = longDay is not null && parts.TryGetValue("long_day_failures", out var lf)
            && int.TryParse(lf, NumberStyles.Integer, CultureInfo.InvariantCulture, out var lfv) && lfv >= 1 ? lfv : null;
        DateTime? boundaryRewritten = parts.TryGetValue("boundary_done", out var bd)
            && DateTime.TryParseExact(bd, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var bdv) ? bdv : null;

        DateTime? newBoundaryRewrite = parts.TryGetValue("new_boundary_rewrite", out var nb)
            && DateTime.TryParseExact(nb, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var nbv) ? nbv : null;
        parts.TryGetValue("new_boundary_digest", out var newBoundaryDigest);
        parts.TryGetValue("new_boundary_mat", out var newBoundaryMat);
        if (newBoundaryRewrite is null || string.IsNullOrEmpty(newBoundaryDigest) || string.IsNullOrEmpty(newBoundaryMat))
        {
            newBoundaryDigest = null;
            newBoundaryMat = null;
        }

        return new QueryStoreDailyCopyMarker(
            f, l, w, state, batch, string.IsNullOrEmpty(healedMat) ? null : healedMat, healedFloor, healedDay, analyzeFrom, analyzeCut, cutMat,
            slices, sliceDay, sliceNext, string.IsNullOrEmpty(sliceMat) ? null : sliceMat, boundaryRewrite, boundaryDigest, boundaryMat,
            longDay, boundaryRewritten, longDayFailures, newBoundaryRewrite, newBoundaryDigest, newBoundaryMat);
    }
}

/// <summary>
/// The Query Store corrected daily copy (#10227): once the corrected hourly reaches the hourly tier's horizon, the legacy daily's days
/// below F (the corrected daily's first whole day) are copied into the corrected daily's materialization, so the corrected daily is the
/// deepest Query Store daily and the router reads it alone for every window. Only then does the legacy hourly freeze.
///
/// <para><b>Order.</b> Newest first, from F down, in bounded batches of the marker's batch size (<see cref="QueryStoreDailyCopyBatchDays"/>
/// days, halved after each batch that outruns the copy's budget, down to 1), each its own
/// transaction with the marker's low edge. Once a day is cut into slices (below), the transaction is per slice, not per day: a day's
/// slices commit one by one and only its last moves the low edge. Every commit leaves the corrected daily contiguous from its new floor to now, and until the
/// last batch the legacy daily reaches further back, so the router reads the legacy daily alone (it is still fed: the freeze has not
/// attached). The corrected daily's partial first day is replaced by the legacy's whole one only where the legacy daily holds it.</para>
///
/// <para><b>Slices (#10560).</b> Both dailies bucket by day, so every row of a day shares one bucket and a day cannot be cut by time.
/// A 1-day batch that outruns the copy's budget doubles the marker's slice count (up to <see cref="QueryStoreDailyCopyMaxSlices"/>),
/// and from then on each day is copied in that many slices, one transaction each. A slice is a contiguous range of the day's server ids
/// (<see cref="QueryStoreDailyCopyServerRanges"/>): server_id is the compression segmentby of both materializations, so a slice's DELETE
/// and INSERT decompress only that range's compressed batches, where a whole-day DELETE decompresses every batch of the day in one
/// transaction. The ranges are open at both ends, so together they cover every row of the day. Each slice deletes and inserts its own
/// range, and its transaction writes the marker's slice cursor, the last one moving the low edge, so a slice rolled back by the budget
/// leaves nothing. Between the slices of one day the corrected daily holds part of a day below the low edge. The router reads the legacy
/// daily while its floor is deeper, so that partial day is not read, with one exception: while the legacy daily's own first day is
/// copied in slices, the two floors are equal and a window over that day reads it in part until its last slice commits. A day of one
/// server is not cut further. The slice count is kept for the days after it: each step up costs a failed pass, so starting every day at
/// one slice again would spend those passes (and raise the error) on every large day. A day's slices count as one batch of the pass's
/// <see cref="QueryStoreDailyCopyBatchesPerPass"/>, so a sliced copy still moves up to that many days a pass, bounded by the batch cap
/// and the budget. A heal of a done copy honours the same cursor, so a day it healed in part is finished before it looks for days to
/// heal again. The cursor names the materialization its slices went into, so a corrected daily rebuilt while a day is under way starts
/// that day again at slice 0. A step-down to more slices keeps the day under way and starts it again at slice 0 of the new count: slice 0 deletes and
/// writes its whole range, and each later slice its own, so the day ends whole whatever the earlier count wrote. A batch of one day that
/// outruns the budget (a heal's single missing day, the short-day rewrite) goes straight to slices, since halving a day count cannot
/// make a one-day batch smaller. A budget that runs out with no batch under way (the heal's cut, or a read before a batch) leaves a
/// 1-day marker as it is, since more slices cannot make those shorter.</para>
///
/// <para><b>Level-triggered.</b> F is pinned in the marker. While the legacy daily exists, a pass compares the legacy daily's days
/// below F with the corrected materialization day by day and copies the days the materialization lacks, so a dropped or rebuilt
/// corrected daily heals itself. Once the copy is whole the compare runs when the corrected daily's materialization or its oldest
/// bucket has changed since the last compare (the marker keeps both), and otherwise once a UTC day; every other pass reads the
/// marker, the materialization and its oldest bucket, and stops. A marker lost on a frozen store is written again with a floor no lower than the day the corrected
/// daily's source starts, and only missing days are copied.</para>
///
/// <para><b>One lock.</b> A session advisory lock on <see cref="QueryStoreDailyCopyLockKey"/>, taken by try-lock and held across every
/// batch and the marker write; the slice runner (<see cref="RollupBackfill.RunSliceAsync"/>) takes the same key before it refreshes
/// the corrected daily. A busy lock skips the pass.</para>
///
/// <para><b>Refusal.</b> A copy that cannot run (no materialization, a non-finalized aggregate, DML denied to the service role, a
/// failed batch, a batch that outran the copy's budget and can still be cut smaller) counts one failed pass in <see cref="QueryStoreDailyCopyFailuresKey"/>; from <see cref="QueryStoreDailyCopyAlertAfter"/>
/// failed passes it logs an error naming the cause. A day or slice that outran the budget and cannot be cut smaller (#10580, #10649) counts none:
/// it is left to the long-batch step, which counts its own failed runs. The marker stays short of done, so the freeze waits.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the copy's rows, under server 0.</summary>
    public const string QueryStoreDailyCopyOwner = "store_maintenance";

    /// <summary>The state key of the copy's marker.</summary>
    public const string QueryStoreDailyCopyKey = "qs_corrected_daily_copy";

    /// <summary>The state key of the copy's count of failed passes in a row.</summary>
    public const string QueryStoreDailyCopyFailuresKey = "qs_corrected_daily_copy_failures";

    /// <summary>The session advisory lock key the copy and the slice runner share.</summary>
    public const long QueryStoreDailyCopyLockKey = 1022710227L;

    /// <summary>Days per batch.</summary>
    public const int QueryStoreDailyCopyBatchDays = 30;

    /// <summary>The most slices a 1-day batch is cut into (#10560). A slice that still outruns the budget at this count cannot be cut
    /// smaller, so the hourly pass leaves it to the long-batch step (#10649) and counts no failure, whatever number of servers its
    /// range holds.</summary>
    public const int QueryStoreDailyCopyMaxSlices = 64;

    /// <summary>
    /// The server id ranges of one day cut into at most <paramref name="slices"/> slices (#10560): the day's distinct server ids, in order,
    /// in groups of near-equal size, each group the range from its first id to the next group's first id. The first range is open below
    /// and the last open above (null), so the ranges cover every server id. Fewer servers than slices give one range per server, and no
    /// server gives one open range. The legacy daily's days below F do not change, so the ranges of a day are the same on every pass.
    /// </summary>
    internal static List<(int? From, int? To)> QueryStoreDailyCopyServerRanges(IReadOnlyList<int> serverIds, int slices)
    {
        var count = Math.Min(Math.Max(1, slices), Math.Max(1, serverIds.Count));
        var ranges = new List<(int? From, int? To)>(count);
        for (var k = 0; k < count; k++)
        {
            int? from = k == 0 ? null : serverIds[k * serverIds.Count / count];
            int? to = k == count - 1 ? null : serverIds[(k + 1) * serverIds.Count / count];
            ranges.Add((from, to));
        }

        return ranges;
    }

    /// <summary>The predicate of one server id range, appended to a statement's WHERE: empty for the open range.</summary>
    internal static string QueryStoreDailyCopyServerRangeSql((int? From, int? To) range) => string.Create(CultureInfo.InvariantCulture,
        $"{(range.From is int from ? $" AND server_id >= {from}" : string.Empty)}{(range.To is int to ? $" AND server_id < {to}" : string.Empty)}");

    /// <summary>Batches per pass. The rest is the next pass's.</summary>
    public const int QueryStoreDailyCopyBatchesPerPass = 12;

    /// <summary>Failed passes in a row before the copy logs an error.</summary>
    public const int QueryStoreDailyCopyAlertAfter = 3;

    /// <summary>The copy's own budget inside the Periodic pass (<see cref="RunQueryStoreDailyCopyStepAsync"/>): when it runs out the
    /// statement under way is cancelled, its batch rolls back, and the rest of the pass still runs.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyBudget = TimeSpan.FromMinutes(2);

    /// <summary>Once this much of the pass has gone the copy starts no new batch; the batch under way finishes or rolls back.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyBatchCap = TimeSpan.FromMinutes(1);

    /// <summary>The budget of the work after the copy's batches (the ANALYZE, the heal stamp and the pass record), linked to the pass's.
    /// When it runs out the ANALYZE stops at the chunk under way and the copy step returns, so the steps after it still run. The chunks
    /// of the whole copy's [AnalyzeFrom, F) not analyzed yet stay pending in the marker for a later pass. A chunk whose own ANALYZE is cut
    /// on two passes in a row is skipped (autovacuum has its statistics) and the chunks after it stay pending. The chunks a pass wrote
    /// outside that range (days a heal wrote back) that the budget cuts are left to autovacuum.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyFinishBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// #10580: the budget of the long-batch step (<see cref="RunQueryStoreDailyCopyLongBatchAsync"/>), which copies the one batch the
    /// hourly pass cannot: a day of one server, or a slice of a several-server day that cannot be cut smaller (#10649: its range holds one
    /// server, or the marker is at the most slices), cannot be cut into smaller slices (#10560), so when its DELETE and INSERT outrun
    /// <see cref="QueryStoreDailyCopyBudget"/> every hourly pass rolled it back and counted a failure, and the marker never moved. The
    /// hourly pass cannot give it more time, because its steps after the copy keep their reserve (#10609, #10610). So the batch runs
    /// outside that pass, on its own 15 minutes. A run that fails uses the day's one attempt on that UTC day, and the next UTC day tries
    /// again. A run that copies uses no attempt (#10649), so the next heavy slice of the same day runs on the same UTC day. Each statement of the copy still has its own 300 s command
    /// timeout, so the DELETE and the INSERT of the day each get up to 5 of those minutes.
    /// </summary>
    public static readonly TimeSpan QueryStoreDailyCopyLongBatchBudget = TimeSpan.FromMinutes(15);

    /// <summary>How long each write after a spent finish budget may take (the marker, the heal stamp, the pass record): the budget is
    /// gone, so each runs on a short timeout of its own, linked to the pass's.</summary>
    private static readonly TimeSpan QueryStoreDailyCopyAfterCutTimeout = TimeSpan.FromSeconds(10);

    /* The day an empty corrected daily last logged its wait, per store (host, port and database), so the line is written once a day
       for each store. */
    private static readonly ConcurrentDictionary<string, long> s_queryStoreDailyCopyEmptyLoggedDay = new(StringComparer.Ordinal);

    /* #10580: the long day and the UTC day the long-batch step last ran it, per store (host, port and database). In memory, so a service
       restart can run the step again on the day it already ran (the step's budget bounds that). */
    private static readonly ConcurrentDictionary<string, (DateTime LongDay, DateTime RanOn)> s_queryStoreDailyCopyLongBatchRan = new(StringComparer.Ordinal);

    /// <summary>How long a copy statement waits for a lock (a compression or refresh job) before the pass gives up and counts a failure.</summary>
    internal const string QueryStoreDailyCopyLockTimeout = "30s";

    /// <summary>#10429: lifts TimescaleDB's per-transaction decompression limit for the transaction it runs in (<c>set_config</c> with
    /// is_local, so it reverts at COMMIT or ROLLBACK), and does nothing on a store whose TimescaleDB has no such setting.</summary>
    internal const string LiftDecompressionLimitForTransactionSql =
        "SELECT set_config('timescaledb.max_tuples_decompressed_per_dml_transaction', '0', true) "
        + "WHERE current_setting('timescaledb.max_tuples_decompressed_per_dml_transaction', true) IS NOT NULL";

    private const string QueryStoreDailyCopyColumns =
        "server_id, server_name, database_name, module_name, query_hash, bucket, execution_count_sum, duration_us_weighted_sum, "
        + "cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count";

    internal static readonly string ReadQueryStoreDailyCopyStateSql = $@"
SELECT state_value FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{QueryStoreDailyCopyOwner}' AND state_key = $1";

    internal static readonly string UpsertQueryStoreDailyCopyStateSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{QueryStoreDailyCopyOwner}', $1, $2, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    internal static readonly string DeleteQueryStoreDailyCopyStateSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{QueryStoreDailyCopyOwner}' AND state_key = $1";

    /// <summary>Is the corrected daily a finalized aggregate? The catalog row read as JSON, so a TimescaleDB without the column (every
    /// aggregate finalized) answers true.</summary>
    internal static readonly string QueryStoreCorrectedDailyFinalizedSql = $@"
SELECT coalesce((to_jsonb(ca) ->> 'finalized')::boolean, true)
FROM _timescaledb_catalog.continuous_agg AS ca
WHERE ca.user_view_schema = 'collect' AND ca.user_view_name = '{QueryStoreStatsCorrectedDailyView}'";

    /// <summary>Reads the copy's marker: null when there is none. Throws when the read fails, so a caller reads a failure as unmeasured.</summary>
    public static async Task<QueryStoreDailyCopyMarker?> ReadQueryStoreDailyCopyMarkerAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(QueryStoreDailyCopyKey);
        return QueryStoreDailyCopyMarker.Parse(await read.ExecuteScalarAsync(cancellationToken) as string);
    }

    /// <summary>
    /// The floor every refresh of the corrected daily is clamped to, or null when no copy has started. It is the marker's F, with one
    /// exception (#10343): a frozen store (the copy whole and the legacy hourly's policy detached) whose raw table still holds rows
    /// below F. The legacy daily is the only other holder of the days below F, and a legacy hourly that was rebuilt on a frozen store
    /// (its CASCADE emptied the legacy daily, and a frozen hourly is never refilled) leaves the copy nothing to heal them from. Those
    /// days still have source rows, so the floor drops to the first day the source and raw both hold whole: the midnight at or after
    /// the later of their oldest rows, the same edge the copy's heal uses. The day those rows fall in is held only in part, so it
    /// stays as the copy has it. A rebuilt corrected daily holds every whole day raw holds. Raw is read only when the caller's range
    /// starts below F (<paramref name="fromUtc"/>), so a store whose raw starts at or above F (the default raw retention is far
    /// shorter than the corrected hourly's reach, which is what the freeze waits for) clamps to F as before.
    /// <para>#10626: every store with a marker, frozen or not, also raises the floor above F to the first midnight at or after the
    /// interval hourly's oldest row, whatever the range's start. Source retention can leave a day at or above F held in part by the
    /// source while the corrected daily holds it whole, and a refresh over it would replace its totals with the sums of the hours the
    /// source still holds. The copy's heal covers only the days below F on a store that is not frozen, so nothing would put them back.
    /// That day stays as it is, but only when the corrected daily holds a row for it: with no row there (a rebuilt corrected daily)
    /// nothing whole can be overwritten, so the floor is that day's midnight and the refresh materializes it from the part the source
    /// holds. Only the #10343 lowering below F is gated on a frozen store.</para>
    /// <para>What changes on an intact store: when the legacy daily is still whole (the legacy hourly was not rebuilt), the copy
    /// has already put every day below F in the corrected daily from the legacy daily. A refresh that starts below F now
    /// re-materializes the whole days in [that lowest day, F) from the source, replacing the copied legacy rows with corrected
    /// values. That is intended: as in the heal, a whole day gets corrected values and only a partial day keeps the legacy copy.</para>
    /// </summary>
    public static async Task<DateTime?> ReadQueryStoreDailyRefreshFloorAsync(
        NpgsqlConnection connection, DateTime fromUtc, CancellationToken cancellationToken, DateTime? utcNow = null, DateTime? toUtc = null,
        Func<Task>? betweenChunkAndBucketReads = null)
    {
        if (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken) is not { } marker)
        {
            return null;
        }

        /* #10830: the droppable-chunk bound is read before the oldest bucket. The retention job takes no lock here, so a chunk dropped
           between the two reads shows in the oldest-bucket read that follows (its rows are gone). With the reads the other way round,
           the oldest bucket read inside the chunk and a chunk read after the drop left the floor on days whose source rows were gone. A
           drop before or after both reads is seen by both. */
        var droppable = await ReadDroppableSourceChunkEndAsync(connection, QueryStoreStatsIntervalHourlyView, IntervalRetentionSpan, utcNow, cancellationToken);
        if (betweenChunkAndBucketReads is not null)
        {
            await betweenChunkAndBucketReads();
        }

        /* The interval hourly's oldest bucket, read the way ReadCorrectedHourlyOldestBucketAsync reads the corrected hourly's: the
           materialization's min below its oldest chunk's edge, not a min(bucket) over the compressed view planned over every chunk.
           A view that is not a continuous aggregate, or whose materialization holds no row, reads the view itself, so the answer is the
           one the view gives. */
        DateTime? oldestSource = null;
        if (await ReadMaterializationFromCatalogAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is { } intervalMaterialization)
        {
            oldestSource = await ReadMaterializationOldestBucketAsync(connection, intervalMaterialization, cancellationToken);
        }

        oldestSource ??= await ReadOldestBucketAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken);
        if (oldestSource is not DateTime source)
        {
            /* #10720 and #10692 item 1: an interval hourly that holds no row (a collection outage longer than its 7-day retention, or a
               rebuild that has not refilled) gives a refresh of the corrected daily nothing to read, and a refresh over a range its source
               holds no row in deletes the rows the corrected daily holds there. The marker's F as the floor would let a forced repair
               empty every retained day at or above F, days nothing can put back. The floor is past every range, so nothing runs, the
               answer ReadIntervalDailyRefreshFloorAsync gives an aggregate whose source is empty. This is the stricter of the two floors
               the two issues gave this path, so it runs first: #10692 item 1 moved the floor past the newest day the corrected daily
               holds, which still lets a range past that day run from an empty source. The floor here is past those days too and does not
               read the corrected daily, so the newest-day floor has no case left on this path. A corrected daily that holds no row has
               nothing to lose, and the refresh of an empty source over it changes nothing, so the answer does not look at it. */
            return DateTime.MaxValue;
        }

        /* The heal's rule (see "The heal's upper edge" in CopyUnderLockAsync): a day the source or raw holds only in part, the day the
           later of their oldest rows falls in, is left to the copy (it came from the legacy daily), and only a day both hold whole is
           rebuilt from the source. CeilDay leaves a midnight oldest row as it is, so that day is whole and rebuilt. Only a frozen store
           (the copy whole and the legacy hourly's policy detached) lowers the floor this way (#10343). */
        var floor = marker.Floor;
        if (fromUtc < marker.Floor && marker.IsDone
            && await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false
            && await ScalarAsync(connection, "SELECT min(collection_time) FROM collect.query_store_stats", cancellationToken) is DateTime raw
            && raw < marker.Floor)
        {
            var lowest = CeilDay(source > raw ? source : raw);
            floor = lowest < marker.Floor ? lowest : marker.Floor;
        }

        /* #10626: source retention can move the interval hourly's oldest row to the middle of a day at or above F, from the day after a
           copy starts. The corrected daily still holds that day whole (from when the source held all of it), and a refresh over it
           recomputes it from the hours the source still holds, so its good totals are lost. The copy's heal covers only the days below
           F on a store that is not frozen, so nothing puts the earlier hours back. The source alone sets this edge: a refresh of the
           daily reads the source's rows, so a day raw holds only in part (the default raw retention starts mid-day above F) is still
           whole in the source and stays rebuilt from F.
           The day is skipped only when the corrected daily holds a row for it. With no row there (a rebuilt corrected daily, or a
           CASCADE that emptied it) nothing whole can be overwritten, and a floor past the day would leave it out for good: the interval
           hourly's retention coverage gate would read the corrected daily as starting after the source and stay Short on every run.
           A partial day below F is left to the copy as before, so only a source day at or above F is read here. */
        var sourceWhole = CeilDay(source);
        if (source > source.Date && source.Date >= marker.Floor
            && !await QueryStoreCorrectedDailyHoldsDayAsync(connection, source.Date, cancellationToken))
        {
            sourceWhole = source.Date;
        }

        floor = sourceWhole > floor ? sourceWhole : floor;

        /* #10692: the interval hourly's retention job does not take the copy's lock and drops a chunk once it is eligible, so the
           corrected daily keeps what it holds over the days of a chunk the retention can drop, and the floor moves past them. The rule,
           its one-day margin and its condition are in RaiseFloorPastDroppableSourceChunksAsync. */
        return await RaiseFloorPastDroppableSourceChunksAsync(
            connection, droppable, QueryStoreStatsCorrectedDailyView, floor, fromUtc, toUtc, cancellationToken);
    }

    /// <summary>
    /// The day a forced refresh of <paramref name="aggregateView"/> must stay above because its source's retention job can drop the source
    /// rows under it (#10692, #10720 item 6). Returns <paramref name="floor"/> raised to the first midnight at or after the range end of
    /// the newest source chunk that is eligible within <see cref="RetentionEligibleMargin"/>, or <paramref name="floor"/> unchanged.
    /// <paramref name="droppable"/> is that chunk's range end, which the caller reads with <see cref="ReadDroppableSourceChunkEndAsync"/>
    /// (null when no chunk is eligible), so it can read it before the source's oldest bucket (#10830).
    /// <para>The retention job does not take the copy's lock and drops a chunk once its range end is older than the policy's
    /// retention window. A refresh of [floor, to) recomputes each day from the source, so a day whose source chunk is
    /// dropped while it runs is rebuilt from nothing and the aggregate's rows for it are deleted, with nothing to put them back. Every
    /// chunk counts, not only the oldest: when the job is behind, two chunks are eligible, and a floor past the first leaves the second
    /// open to the same loss.</para>
    /// <para>The margin is one day, not the instant the chunk becomes eligible. A forced repair can run for hours, newest days first,
    /// so the oldest days are refreshed last, and the retention job runs on its own schedule inside that span. A chunk that will be
    /// eligible within a day counts now. The cost is that the newest day at the retention edge cannot be repaired until its chunk is
    /// dropped. The retention span is the constant <see cref="RetentionPolicies"/> arms for the source, the same figure the policy job
    /// carries as its <c>drop_after</c>.</para>
    /// <para>The floor moves only when the aggregate holds a row in the part of those days that [<paramref name="fromUtc"/>,
    /// <paramref name="toUtc"/>) covers: with no row there nothing can be deleted, and a rebuilt aggregate still fills those days from
    /// the source until the retention takes them. This method makes that one read of the aggregate and none of the chunk catalog.</para>
    /// </summary>
    internal static async Task<DateTime> RaiseFloorPastDroppableSourceChunksAsync(
        NpgsqlConnection connection, DateTime? droppable, string aggregateView,
        DateTime floor, DateTime fromUtc, DateTime? toUtc, CancellationToken cancellationToken)
    {
        if (droppable is DateTime droppableEnd
            && CeilDay(droppableEnd) is var droppableTo
            && (fromUtc > floor ? fromUtc : floor) is var coveredFrom
            && (toUtc is DateTime refreshTo && refreshTo < droppableTo ? refreshTo : droppableTo) is var coveredTo
            && droppableTo > coveredFrom
            && coveredTo > coveredFrom
            && await AggregateHoldsRowBetweenAsync(connection, aggregateView, coveredFrom, coveredTo, cancellationToken))
        {
            return droppableTo;
        }

        return floor;
    }

    /// <summary>The range end of the newest chunk of <paramref name="sourceView"/>'s materialization that its retention job can drop within
    /// <see cref="RetentionEligibleMargin"/>, or null when none is eligible (#10692, #10830). The caller reads it BEFORE the source's oldest
    /// bucket: a chunk dropped after this read is then seen in the oldest-bucket read, and one dropped before both is seen by both.</summary>
    internal static async Task<DateTime?> ReadDroppableSourceChunkEndAsync(
        NpgsqlConnection connection, string sourceView, TimeSpan sourceRetention, DateTime? utcNow, CancellationToken cancellationToken)
    {
        var cutoff = (utcNow ?? DateTime.UtcNow) - sourceRetention + RetentionEligibleMargin;
        return await ReadMaterializationFromCatalogAsync(connection, sourceView, cancellationToken) is { } retained
            ? await ScalarAsync(connection, MaterializationNewestEligibleChunkEndSql, cancellationToken, retained.Schema, retained.Name, DateTime.SpecifyKind(cutoff, DateTimeKind.Unspecified)) as DateTime?
            : null;
    }

    /// <summary>How far ahead of its policy a source chunk counts as eligible for the retention job's drop (#10720 item 6): a forced repair
    /// that runs for hours must not start on days whose source chunk the job drops before the repair reaches them.</summary>
    internal static readonly TimeSpan RetentionEligibleMargin = TimeSpan.FromDays(1);

    /// <summary>The newest range end among the materialization's chunks the retention job can drop by the cutoff <c>$3</c> (a chunk whose
    /// range end is at or below it), every such chunk and not only the oldest (#10692). Read from the chunk catalog. Null when no chunk
    /// is eligible.</summary>
    internal const string MaterializationNewestEligibleChunkEndSql = @"
SELECT max(c.range_end::timestamp)
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = $1 AND c.hypertable_name = $2
AND   c.range_end::timestamp <= $3";

    /// <summary>Does <paramref name="view"/> hold a row in [<paramref name="from"/>, <paramref name="to"/>) (#10692)? Read from the catalog's
    /// materialization, and the view itself when it is not a continuous aggregate. The bounds are written into the statement as literals,
    /// so the planner's chunk exclusion keeps the chunks they cover.</summary>
    private static async Task<bool> AggregateHoldsRowBetweenAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var relation = await ReadMaterializationFromCatalogAsync(connection, view, cancellationToken) is { } mat
            ? $"\"{mat.Schema}\".\"{mat.Name}\""
            : $"collect.{view}";
        var lo = from.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        var hi = to.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM {relation} WHERE bucket >= '{lo}'::timestamp AND bucket < '{hi}'::timestamp)", cancellationToken) is true;
    }

    /// <summary>Does the corrected daily hold a row for the day <paramref name="day"/> (#10626)? The day is written into the statement
    /// as a literal, so the planner's chunk exclusion keeps one chunk. The materialization is read from the catalog, and a view that is
    /// not a continuous aggregate is read as the view itself.</summary>
    private static async Task<bool> QueryStoreCorrectedDailyHoldsDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken cancellationToken)
    {
        var relation = await ReadMaterializationFromCatalogAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is { } mat
            ? $"\"{mat.Schema}\".\"{mat.Name}\""
            : $"collect.{QueryStoreStatsCorrectedDailyView}";
        var at = day.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM {relation} WHERE bucket = '{at}'::timestamp)", cancellationToken) is true;
    }

    private static async Task WriteQueryStoreDailyCopyStateAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, string key, string value, CancellationToken cancellationToken)
    {
        using var write = new NpgsqlCommand(UpsertQueryStoreDailyCopyStateSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        write.Parameters.AddWithValue(key);
        write.Parameters.AddWithValue(value);
        await write.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken, params object[] args)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        foreach (var arg in args)
        {
            command.Parameters.AddWithValue(arg);
        }

        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DBNull ? null : value;
    }

    /// <summary>The legacy daily's days in [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) that the materialization
    /// <paramref name="materialization"/> lacks (<paramref name="onlyMissing"/>), or every one of them, newest first, at most
    /// <paramref name="limit"/>. A skip scan over the bucket index on both sides.</summary>
    internal static string QueryStoreDailyCopyDaysSql(string materialization, bool onlyMissing) => $@"
WITH RECURSIVE d(day) AS (
    SELECT (SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView} WHERE bucket >= $1 AND bucket < $2)
    UNION ALL
    SELECT (SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView} WHERE bucket >= $1 AND bucket < d.day)
    FROM d WHERE d.day IS NOT NULL
)
SELECT d.day FROM d
WHERE d.day IS NOT NULL
{(onlyMissing ? $"AND NOT EXISTS (SELECT 1 FROM {materialization} AS m WHERE m.bucket = d.day)" : string.Empty)}
ORDER BY d.day DESC
LIMIT $3";

    /// <summary>The least budget the copy runs on. A pass with less left for it skips the copy, counting neither a failure nor progress.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyMinimumBudget = TimeSpan.FromSeconds(10);

    /// <summary>The copy's budget in a pass with <paramref name="passLeft"/> left, keeping <paramref name="reserve"/> for the steps after
    /// it: min(<see cref="QueryStoreDailyCopyBudget"/>, <paramref name="passLeft"/> - <paramref name="reserve"/>), or null when that is
    /// under <see cref="QueryStoreDailyCopyMinimumBudget"/>.</summary>
    public static TimeSpan? QueryStoreDailyCopyBudgetFor(TimeSpan passLeft, TimeSpan reserve)
    {
        var left = passLeft - reserve;
        var budget = left < QueryStoreDailyCopyBudget ? left : QueryStoreDailyCopyBudget;
        return budget < QueryStoreDailyCopyMinimumBudget ? null : budget;
    }

    /// <summary>
    /// The copy as the Periodic pass runs it: on the budget <see cref="QueryStoreDailyCopyBudgetFor"/> gives for <paramref name="passLeft"/>
    /// and <paramref name="reserve"/> (the steps after the copy), linked to <paramref name="passToken"/>. A pass with too little left skips
    /// the copy: one Information line, <see cref="QueryStoreDailyCopyOutcome.NotDue"/>, and the failure count and the marker as they were.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> RunQueryStoreDailyCopyInPassAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, TimeSpan passLeft, TimeSpan reserve, CancellationToken passToken)
    {
        if (QueryStoreDailyCopyBudgetFor(passLeft, reserve) is not TimeSpan budget)
        {
            logger?.LogInformation(
                "The Query Store corrected daily copy (#10227) skips this pass: {Left:F1} s of the pass are left and {Reserve:F1} s are kept for the steps after it.",
                passLeft.TotalSeconds, reserve.TotalSeconds);
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        using var copyBudget = CancellationTokenSource.CreateLinkedTokenSource(passToken);
        copyBudget.CancelAfter(budget);
        return await RunQueryStoreDailyCopyStepAsync(connection, logger, utcNow, copyBudget, QueryStoreDailyCopyBatchCap, passToken);
    }

    /// <summary>
    /// The copy as a step of the Periodic pass: one pass of <see cref="CopyLegacyQueryStoreDailyAsync"/> on its own budget
    /// <paramref name="copyBudget"/> (linked to the pass's, cancelled by the caller), starting no new batch once <paramref name="batchCap"/>
    /// has gone. When the copy's own budget runs out, the statement under way is cancelled and its batch rolls back; the cancel is caught
    /// here and counted as a failed pass with the cause "budget" (from <see cref="QueryStoreDailyCopyAlertAfter"/> in a row it logs an
    /// error), the marker's batch size halves (down to 1 day, and from there its slice count doubles, #10560, unless no batch was under
    /// way) and otherwise stays where the last committed batch put it, and the answer is
    /// <see cref="QueryStoreDailyCopyOutcome.Copying"/>, so the steps after it still run and the next pass resumes from the marker. A
    /// cancel of <paramref name="passToken"/> (the pass's budget or shutdown) propagates. <paramref name="afterBatch"/> is called with
    /// the count of batches committed after each commit.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> RunQueryStoreDailyCopyStepAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationTokenSource copyBudget, TimeSpan batchCap,
        CancellationToken passToken, Action<int>? afterBatch = null, Action<int>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(copyBudget);
        var clock = Stopwatch.StartNew();
        var underWay = new StrongBox<int>(0);
        try
        {
            return await CopyLegacyQueryStoreDailyAsync(
                connection, logger, utcNow, copyBudget.Token, capSpent: () => clock.Elapsed >= batchCap, afterBatch: afterBatch, passToken: passToken,
                beforeCommit: beforeCommit, batchUnderWay: underWay);
        }
        catch (OperationCanceledException) when (copyBudget.IsCancellationRequested && !passToken.IsCancellationRequested)
        {
            var failedDays = underWay.Value;

            /* #10953: the cancel that ended the copy leaves the connection broken when the server's answer to it does not arrive within
               the connection's Cancellation Timeout (2000 ms by default). The step-down and the pass record below would then each
               fail on it and log a Warning, so the batch would never shrink and the failed pass would never be counted. A reopen that
               fails, or that cannot take the copy's lock back, has logged once: the writes could only fail the same way (or run
               beside another session's marker write), so the pass answers as it did before. A reopen here leaves the copy's lock held
               on the new session (the step-down's own try-lock stacks on it), so it is released once the writes are done. When the
               deferral inside the copy already reopened, the copy's own finally released that lock and the connection is open here. */
            var reopened = connection.State != System.Data.ConnectionState.Open;
            if (!await ReopenAfterBudgetCutAsync(connection, logger, passToken))
            {
                return QueryStoreDailyCopyOutcome.Copying;
            }

            try
            {
                var (next, whole) = await StepDownQueryStoreDailyCopyBatchAsync(connection, logger, failedDays, passToken);
                var what = failedDays > 0 ? "and the batch under way rolled back" : "with no batch under way, so no batch rolled back";
                await RecordQueryStoreDailyCopyPassAsync(
                    connection, logger, QueryStoreDailyCopyOutcome.Refused,
                    string.Create(CultureInfo.InvariantCulture,
                        $"budget: the pass ran out of its budget after {clock.Elapsed.TotalSeconds:F1} s {what}; the next batch takes {next ?? "the same size"}"),
                    passToken, heal: whole);
            }
            finally
            {
                if (reopened)
                {
                    try
                    {
                        await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        logger?.LogDebug("Could not release the Query Store corrected daily copy's lock after its reopen (#10953): {Message}", ex.Message);
                    }
                }
            }

            return QueryStoreDailyCopyOutcome.Copying;
        }
    }

    /// <summary>
    /// #10580: the long-batch step, outside the hourly retention pass. When the marker owes a long day (<see cref="QueryStoreDailyCopyMarker.LongDay"/>:
    /// a day, or one slice of it, that cannot be cut smaller and outran the copy's budget, which the hourly pass then leaves alone), it runs that one batch on
    /// <paramref name="budget"/> (<see cref="QueryStoreDailyCopyLongBatchBudget"/>), linked to <paramref name="stoppingToken"/>, and logs its
    /// start, its finish and the duration. It takes the copy's own lock through <see cref="CopyLegacyQueryStoreDailyAsync"/>, so it never
    /// runs beside the hourly pass's copy or the slice runner: a held lock answers <see cref="QueryStoreDailyCopyOutcome.Busy"/> and
    /// leaves the day's attempt unused. After a failed run it does not run the same long day again on that UTC day: a budget that runs out
    /// rolls the batch back, logs one WARNING naming the day, and the next UTC day tries again. A copied batch uses no attempt (#10649): a long
    /// slice of a several-server day clears the long day, and the next heavy slice of the same day runs on the same UTC day. Answers <see cref="QueryStoreDailyCopyOutcome.NotDue"/> when no
    /// day is owed or the day already ran today. <paramref name="beforeCommit"/> is the copy's own test hook.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> RunQueryStoreDailyCopyLongBatchAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, TimeSpan budget, CancellationToken stoppingToken,
        Action<int>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        QueryStoreDailyCopyMarker? owing;
        try
        {
            owing = await ReadQueryStoreDailyCopyMarkerAsync(connection, stoppingToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read the Query Store corrected daily copy's marker for the long-batch step (#10580): {Message}", ex.Message);
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        if (owing?.LongDay is not DateTime day)
        {
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        var store = string.Create(CultureInfo.InvariantCulture, $"{connection.Host}:{connection.Port}/{connection.Database}");
        if (s_queryStoreDailyCopyLongBatchRan.TryGetValue(store, out var ran) && ran.LongDay == day && ran.RanOn == utcNow.Date)
        {
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        logger?.LogInformation(
            "The Query Store corrected daily copy's long-batch step (#10580) starts on {Day:yyyy-MM-dd}: a day, or one slice of it, that cannot be cut smaller and outran the hourly pass's copy budget, on its own {Minutes:F0} minutes.",
            day, budget.TotalMinutes);
        using var longBudget = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        // #10580: a budget of nothing cuts before any work. CancelAfter(0) only starts a timer, and a batch can commit before it fires.
        if (budget <= TimeSpan.Zero)
        {
            longBudget.Cancel();
        }
        else
        {
            longBudget.CancelAfter(budget);
        }
        var clock = Stopwatch.StartNew();
        QueryStoreDailyCopyOutcome outcome;
        var committed = false;
        try
        {
            outcome = await CopyLegacyQueryStoreDailyAsync(
                connection, logger, utcNow, longBudget.Token, passToken: stoppingToken, afterBatch: _ => committed = true,
                beforeCommit: beforeCommit, longBatch: true);
        }
        catch (OperationCanceledException) when (longBudget.IsCancellationRequested && !stoppingToken.IsCancellationRequested)
        {
            /* The batch rolled back with its transaction and the marker is as it was: the next UTC day tries again. */
            s_queryStoreDailyCopyLongBatchRan[store] = (day, utcNow.Date);
            var cutFailures = await CountLongDayFailureAsync(connection, logger, null, day, owing.LongDayFailures ?? 0, stoppingToken);
            if (cutFailures >= QueryStoreDailyCopyAlertAfter)
            {
                logger?.LogError(
                    "The Query Store corrected daily copy's long-batch step (#10580) has failed {Failures} runs in a row on {Day:yyyy-MM-dd}: the batch outran its {Minutes:F0} minutes and rolled back ({Seconds:F1} s). The copy cannot finish while that day is not copied, so the legacy Query Store hourly keeps refreshing. Check the store for lock waits, compression or refresh jobs and slow storage while the step runs: it tries again on the next UTC day.",
                    cutFailures, day, budget.TotalMinutes, clock.Elapsed.TotalSeconds);
            }
            else
            {
                logger?.LogWarning(
                    "The Query Store corrected daily copy's long-batch step (#10580) could not copy {Day:yyyy-MM-dd} within {Minutes:F0} minutes ({Seconds:F1} s): the batch rolled back, and the next UTC day tries again.",
                    day, budget.TotalMinutes, clock.Elapsed.TotalSeconds);
            }

            return QueryStoreDailyCopyOutcome.Copying;
        }

        if (outcome == QueryStoreDailyCopyOutcome.Busy)
        {
            logger?.LogInformation("The Query Store corrected daily copy's long-batch step (#10580) found the copy's lock held and tries again on its next run.");
            return outcome;
        }

        QueryStoreDailyCopyMarker? after = null;
        try
        {
            after = await ReadQueryStoreDailyCopyMarkerAsync(connection, stoppingToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read the Query Store corrected daily copy's marker after the long-batch step (#10580): {Message}", ex.Message);
        }

        if (after is not null && after.LongDay != day && committed && after.SliceDay == day)
        {
            /* #10704: the cursor still names the day, so the commit was a slice that was not the day's last (the last slice clears it). */
            logger?.LogInformation(
                "The Query Store corrected daily copy's long-batch step (#10580) copied slice {Slice} of {Day:yyyy-MM-dd} in {Seconds:F1} s. The day's next slices are left to the hourly pass.",
                after.SliceNext, day, clock.Elapsed.TotalSeconds);
        }
        else if (after is not null && after.LongDay != day && committed)
        {
            logger?.LogInformation(
                "The Query Store corrected daily copy's long-batch step (#10580) copied {Day:yyyy-MM-dd} in {Seconds:F1} s.", day, clock.Elapsed.TotalSeconds);
        }
        else if (after is not null && after.LongDay != day)
        {
            /* The pass cleared the day with no copy (it logged why): the copy no longer needs it. */
            logger?.LogInformation(
                "The Query Store corrected daily copy's long-batch step (#10580) copied nothing for {Day:yyyy-MM-dd}: the copy no longer needs it ({Seconds:F1} s).", day, clock.Elapsed.TotalSeconds);
        }
        else
        {
            /* #10649: only a failed run uses the day's attempt for the UTC day. A copied slice of a several-server day clears the long
               day, and a second heavy slice of the same day runs on the same UTC day. */
            s_queryStoreDailyCopyLongBatchRan[store] = (day, utcNow.Date);
            var failures = await CountLongDayFailureAsync(connection, logger, after, day, owing.LongDayFailures ?? 0, stoppingToken);
            if (failures >= QueryStoreDailyCopyAlertAfter)
            {
                logger?.LogError(
                    "The Query Store corrected daily copy's long-batch step (#10580) has failed {Failures} runs in a row on {Day:yyyy-MM-dd} (outcome {Outcome}, {Seconds:F1} s). The copy cannot finish while that day is not copied, so the legacy Query Store hourly keeps refreshing. Check the store for lock waits, compression or refresh jobs and slow storage while the step runs: it tries again on the next UTC day.",
                    failures, day, outcome, clock.Elapsed.TotalSeconds);
            }
            else
            {
                logger?.LogWarning(
                    "The Query Store corrected daily copy's long-batch step (#10580) did not copy {Day:yyyy-MM-dd} (outcome {Outcome}, {Seconds:F1} s): the next UTC day tries again.",
                    day, outcome, clock.Elapsed.TotalSeconds);
            }
        }

        return outcome;
    }

    /// <summary>#10580: counts one failed run of the long-batch step in the marker's <c>long_day_failures</c> and returns the count. The
    /// write is outside any transaction, on a short timeout (<see cref="AfterCutTimeout"/>), and a connection the budget cut broke is closed and
    /// opened again first, and a read or write that fails is logged at Warning, naming the day, and ignored: the returned count is then
    /// the prior count plus one. <paramref name="current"/> is the marker the caller read
    /// after the run, or null to read it here. The count is written only while the marker still owes <paramref name="day"/>.</summary>
    private static async Task<int> CountLongDayFailureAsync(
        NpgsqlConnection connection, ILogger? logger, QueryStoreDailyCopyMarker? current, DateTime day, int priorFailures, CancellationToken pass)
    {
        var failures = priorFailures + 1;
        using var shortWait = AfterCutTimeout(pass);
        try
        {
            /* #10580: the budget cut that ends a run cancels the statement under way on this connection. A server that does not answer the
               cancel within the connection's Cancellation Timeout leaves Npgsql with a broken connection, so the read and the write
               below would fail on every such run, no run would be counted, and the ERROR would never come. The connection object is
               closed and opened again (it reopens with its own connection string) before them. */
            if (connection.State != System.Data.ConnectionState.Open)
            {
                await connection.CloseAsync();
                await connection.OpenAsync(shortWait.Token);
            }

            current ??= await ReadQueryStoreDailyCopyMarkerAsync(connection, shortWait.Token);
            if (current?.LongDay == day)
            {
                failures = (current.LongDayFailures ?? 0) + 1;
                await WriteQueryStoreDailyCopyStateAsync(
                    connection, null, QueryStoreDailyCopyKey, (current with { LongDayFailures = failures }).Serialize(), shortWait.Token);
            }
        }
        catch (Exception ex) when (!pass.IsCancellationRequested)
        {
            logger?.LogWarning(
                "Could not count the long-batch step's failed run on {Day:yyyy-MM-dd} in the Query Store corrected daily copy's marker (#10580), so the failure count may be behind: {Message}",
                day, ex.Message);
        }

        return failures;
    }

    /// <summary>What one batch of <paramref name="marker"/> copies, for the budget line: "15 days", or "1 day in 4 slices".</summary>
    internal static string DescribeQueryStoreDailyCopyBatch(QueryStoreDailyCopyMarker marker) => marker.BatchDays == 1 && marker.Slices > 1
        ? string.Create(CultureInfo.InvariantCulture, $"1 day in {marker.Slices} slices")
        : string.Create(CultureInfo.InvariantCulture, $"{marker.BatchDays} days");

    /// <summary>
    /// The next smaller batch after one outran the copy's budget, written under the copy's lock: the batch size halves down to 1 day, and
    /// from 1 day the slice count doubles up to <see cref="QueryStoreDailyCopyMaxSlices"/> (#10560), so a day too large for the budget is
    /// still copied, a slice at a time (#10649: a slice that outruns the budget at the most slices, or one whose range holds one server, is
    /// deferred to the long-batch step before this runs). A batch of one day (<paramref name="failedDays"/>) goes straight to slices, whatever the batch
    /// size: halving a day count cannot make it smaller, and each halving would cost one more failed pass. At 1 day with no batch under
    /// way (<paramref name="failedDays"/> 0: the heal's cut or a read before a batch outran the budget) the marker stays as it is, since
    /// more slices cannot make those shorter. A new slice count keeps the day
    /// under way and starts it again at slice 0 (a slice of one count is not a slice of another, and a heal lists only days with no row,
    /// so a cursor dropped here would leave the day in part for good). At the most slices the cursor stays. The deferral to the long-batch step
    /// takes that case first, so the step-down sees it only when the deferral's marker write failed, and then the slice that outran the
    /// budget is the next pass's first batch. Returns the new batch's description (<see cref="DescribeQueryStoreDailyCopyBatch"/>), or
    /// null when there is no marker or the lock or the write could not be had (the size then stays as it is), and whether the marker says
    /// the copy is whole (the batch was the heal's), read before the lock so a busy lock still names the heal.
    /// </summary>
    private static async Task<(string? Next, bool Whole)> StepDownQueryStoreDailyCopyBatchAsync(
        NpgsqlConnection connection, ILogger? logger, int failedDays, CancellationToken cancellationToken)
    {
        var whole = false;
        try
        {
            whole = (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken))?.IsDone == true;

            /* #10953: after a reopen the session already holds the copy's lock (ReopenAfterBudgetCutAsync took it), and a session
               advisory lock stacks, so this try-lock succeeds and its unlock below balances it. */
            if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
            {
                return (null, whole);
            }

            try
            {
                if (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken) is not { } marker)
                {
                    return (null, whole);
                }

                /* #10560: no batch was under way (the heal's cut, a day list, a count or the server id read outran the budget). More
                   slices cannot make any of those shorter, so at 1 day the marker stays as it is. */
                if (failedDays == 0 && marker.BatchDays == 1)
                {
                    return (DescribeQueryStoreDailyCopyBatch(marker), marker.IsDone);
                }

                var smaller = marker.BatchDays > 1 && failedDays != 1
                    ? marker with { BatchDays = Math.Max(1, marker.BatchDays / 2) }
                    : marker.Slices >= QueryStoreDailyCopyMaxSlices
                        ? marker with { BatchDays = 1 }
                        : marker with { BatchDays = 1, Slices = Math.Min(QueryStoreDailyCopyMaxSlices, marker.Slices * 2), SliceNext = 0 };
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, smaller.Serialize(), cancellationToken);
                return (DescribeQueryStoreDailyCopyBatch(smaller), smaller.IsDone);
            }
            finally
            {
                await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (whole)
            {
                logger?.LogWarning("Could not make the heal batch of the whole Query Store corrected daily copy smaller (#10227): {Message}", ex.Message);
            }
            else
            {
                logger?.LogWarning("Could not make the Query Store corrected daily copy's batch smaller (#10227): {Message}", ex.Message);
            }

            return (null, whole);
        }
    }

    /// <summary>
    /// One pass of the copy (see the type's remarks). Runs on the Periodic pass's connection before the freeze step, which attaches only
    /// once the marker is done. Never throws but for cancellation: every failure is an outcome. <paramref name="maxBatches"/> bounds the
    /// pass (<see cref="QueryStoreDailyCopyBatchesPerPass"/> by default); the rest is the next pass's. <paramref name="capSpent"/>, read
    /// before every batch after the first, stops the pass from starting another batch. The work after the batches (the ANALYZE, the heal
    /// stamp and the pass record) runs on a budget of its own, <paramref name="finishBudget"/> (<see cref="QueryStoreDailyCopyFinishBudget"/>
    /// by default) from the end of the batches, linked to <paramref name="passToken"/> when one is given: a cancel of the copy's own budget
    /// there is not read as a batch that outran it, and a finish budget that runs out leaves the rest of that work to a later pass.
    /// <paramref name="beforeCommit"/> is called inside each batch's transaction, after its INSERT and before its commit, with the count of
    /// rows it inserted, and a cancel of <paramref name="cancellationToken"/> there rolls the batch back. <paramref name="batchUnderWay"/>
    /// holds the day count of the batch whose transaction is open, 0 between batches, so a caller that catches the budget's cancel knows
    /// whether a one-day batch outran it. <paramref name="longBatch"/> (#10580) is the long-batch step's pass
    /// (<see cref="RunQueryStoreDailyCopyLongBatchAsync"/>): it copies the marker's long day and ends with that commit, where every other
    /// pass leaves that day alone. In that pass <paramref name="afterBatch"/> is called only for the long day's own commit.
    /// <paramref name="lockTimeout"/> (#10711) is a test seam: production passes null and gets <see cref="QueryStoreDailyCopyLockTimeout"/>.
    /// A test that holds a chunk on purpose passes a short one, such as "1s", so the cut it checks does not wait out 30 s. It is
    /// bound as a parameter of set_config, as the restore in the finally block is.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> CopyLegacyQueryStoreDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken,
        int maxBatches = QueryStoreDailyCopyBatchesPerPass, Func<bool>? capSpent = null, Action<int>? afterBatch = null,
        CancellationToken? passToken = null, TimeSpan? finishBudget = null, Action<int>? beforeCommit = null, StrongBox<int>? batchUnderWay = null,
        bool longBatch = false, string? lockTimeout = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var pass = passToken ?? cancellationToken;
        var finishSpan = finishBudget ?? QueryStoreDailyCopyFinishBudget;

        /* The work after the batches runs on its own budget, started when the batches end and linked to the pass's. */
        using var finish = CancellationTokenSource.CreateLinkedTokenSource(pass);

        QueryStoreDailyCopyMarker? marker;
        try
        {
            if (!await DetectAsync(connection, cancellationToken))
            {
                return QueryStoreDailyCopyOutcome.NotDue;
            }

            using (var exists = new NpgsqlCommand(LegacyQueryStorePairExistsSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                /* No legacy daily (or any other of the four): no copy, and the freeze read answers NotReached as it does for such a store. */
                if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return QueryStoreDailyCopyOutcome.NotDue;
                }
            }

            marker = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
            if (marker is null
                && !LegacyQueryStoreHourlyFreezes(await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken), utcNow))
            {
                return QueryStoreDailyCopyOutcome.NotDue;
            }

            /* A whole copy whose last heal check saw this materialization at this floor today has nothing to heal: the check runs again
               when the corrected daily is rebuilt or its oldest bucket moves, and otherwise once a UTC day. The marker's day is compared
               first, so a check due again reads nothing more. Then the materialization's schema and name from two TimescaleDB catalog
               rows (the information view joins far more to answer the same), and one statement that asks whether the stamped oldest
               bucket is still the oldest (MaterializationOldestBucketIsSql): its literal bounds keep the planner to the chunk that holds
               that bucket and any below it. Reading the oldest bucket itself needs the oldest chunk's edge from the chunk view first,
               and a min(bucket) with no bound is planned over every chunk, which the session's first plan of it opens one by one. */
            /* #10560: a heal with a day's slices under way, or a boundary day's rewrite owed, never takes this shortcut, so the next
               pass finishes that day. */
            /* #10580: a marker that owes a long day never takes it either: the pass (or the long-batch step) checks that the copy still
               needs that day, and clears it when it does not. */
            if (marker is { IsDone: true, AnalyzeFrom: null, SliceDay: null, BoundaryRewrite: null, NewBoundaryRewrite: null, LongDay: null } && marker.HealedDay == utcNow.Date
                && await ReadMaterializationFromCatalogAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is { } current
                && QueryStoreDailyCopyHealIsCurrent(marker, MaterializationIdentity(current))
                && await MaterializationOldestBucketIsAsync(connection, current, marker.HealedFloor, cancellationToken)
                /* #10581: a frozen store whose marker has no boundary_done key does not take the shortcut. An older build healed every pass,
                   so a store that upgrades after 00:00Z nearly always has HealedDay == today, and the shortcut would skip the one-time
                   boundary day rewrite (below) until the next UTC day, by which time the boundary has usually moved. The rewrite would then
                   land on the new, intact boundary day, write the key, and leave the day an older build's cut damaged below the source for
                   good. The key is written by that rewrite, by a first copy completed on this build, or by the heal when the legacy daily has
                   nothing to rewrite the boundary day from (no row for it, or no row at all), so the store takes the shortcut again
                   afterwards. It is the last condition, so a store that would not take the shortcut anyway reads nothing more, and a
                   store whose key is present reads nothing more either. */
                && !(marker.BoundaryRewritten is null
                    && await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false))
            {
                logger?.LogDebug(
                    "Query Store corrected daily copy (#10227): the heal check of {Day:yyyy-MM-dd} is current (same materialization, same oldest bucket), so this pass checks nothing.",
                    marker.HealedDay);
                return QueryStoreDailyCopyOutcome.Done;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Could not read the Query Store corrected daily copy's state (#10227); the pass leaves it as it is: {Message}", ex.Message);
            return QueryStoreDailyCopyOutcome.NotDue;
        }

        var locked = false;
        var priorLockTimeout = "0";
        try
        {
            /* Inside the try: a lock read that times out or loses the connection is this step's failure, not the pass's. */
            if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
            {
                return QueryStoreDailyCopyOutcome.Busy;
            }

            locked = true;

            /* The marker again, under the lock: a halved batch size another session wrote after the first read is kept. A marker that
               was there and is gone now leaves this pass with nothing to do; the next pass reads the store afresh. */
            var underLock = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
            if (marker is not null && underLock is null)
            {
                return QueryStoreDailyCopyOutcome.NotDue;
            }

            marker = underLock;
            priorLockTimeout = await ScalarAsync(connection, "SELECT current_setting('lock_timeout')", cancellationToken) as string ?? "0";
            await ScalarAsync(connection, "SELECT set_config('lock_timeout', $1, false)", cancellationToken, lockTimeout ?? QueryStoreDailyCopyLockTimeout);
            var outcome = await CopyUnderLockAsync(connection, logger, utcNow, marker, maxBatches, capSpent, afterBatch, beforeCommit, batchUnderWay, finish, finishSpan, cancellationToken, pass, longBatch);
            await RecordFinishedPassAsync(connection, logger, outcome.Outcome, outcome.Cause, outcome.Progressed, finish, pass, heal: marker?.IsDone == true);
            return outcome.Outcome;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            StartFinishBudget(finish, finishSpan);

            /* #10429: Npgsql closes the connection on an ERROR in SQLSTATE class 53, 58 or XX (a 53400 from a batch's DML), so the
               refusal below is recorded on a connection that is open again: a closed one drops the record, the failure count never
               rises and the error after QueryStoreDailyCopyAlertAfter refused passes is never logged. The session's advisory lock
               and lock timeout went with the closed session, so the cleanup below is a no-op on the new one. */
            await ReopenBrokenConnectionAsync(
                connection, logger, pass,
                "The Query Store corrected daily copy's connection broke and could not be reopened, so its refusal is not recorded this pass (#10429): {Message}");
            await RecordFinishedPassAsync(connection, logger, QueryStoreDailyCopyOutcome.Refused, ex.Message, progressed: false, finish, pass, heal: marker?.IsDone == true);
            return QueryStoreDailyCopyOutcome.Refused;
        }
        finally
        {
            if (locked)
            {
                try
                {
                    await ScalarAsync(connection, "SELECT set_config('lock_timeout', $1, false)", CancellationToken.None, priorLockTimeout);
                    await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogDebug("Could not release the Query Store corrected daily copy's lock: {Message}", ex.Message);
                }
            }
        }
    }

    private static string MaterializationIdentity((string Schema, string Name) mat) => $"{mat.Schema}.{mat.Name}";

    /// <summary>The pass record on the finish budget: a record the budget cut is skipped (the next pass records its own outcome), and a
    /// cancel of the pass propagates. A pass that moved the copy on (a batch, or the pending ANALYZE advanced, recorded a cut or skipped a
    /// chunk) records on a short timeout of its own (<see cref="QueryStoreDailyCopyAfterCutTimeout"/>) once the finish budget is spent, so
    /// its outcome still clears the failure count, and a record that timeout cuts is logged as such. A Refused or NotDue outcome returned
    /// before the batches never starts the finish budget, so its record runs on the pass's token.</summary>
    private static async Task RecordFinishedPassAsync(
        NpgsqlConnection connection, ILogger? logger, QueryStoreDailyCopyOutcome outcome, string? cause, bool progressed,
        CancellationTokenSource finish, CancellationToken pass, bool heal = false)
    {
        if (progressed && finish.IsCancellationRequested)
        {
            using var shortWait = AfterCutTimeout(pass);
            if (!await RunOnFinishBudgetAsync(() => RecordQueryStoreDailyCopyPassAsync(connection, logger, outcome, cause, shortWait.Token, heal), shortWait, pass))
            {
                logger?.LogInformation("The Query Store corrected daily copy (#10227) could not record the pass within its {Seconds:F0} s write timeout (outcome {Outcome}).",
                    QueryStoreDailyCopyAfterCutTimeout.TotalSeconds, outcome);
            }

            return;
        }

        try
        {
            await RecordQueryStoreDailyCopyPassAsync(connection, logger, outcome, cause, finish.Token, heal);
        }
        catch (OperationCanceledException) when (finish.IsCancellationRequested && !pass.IsCancellationRequested)
        {
            logger?.LogInformation("The Query Store corrected daily copy (#10227) ran out of its finish budget before it recorded the pass (outcome {Outcome}).", outcome);
        }
    }

    /// <summary>The materialization hypertable of the continuous aggregate <c>collect.$1</c> from two TimescaleDB catalog rows (the same
    /// schema and name <see cref="ResolveMaterializationAsync"/> reads from the information view, and no chunk is opened to answer it).
    /// No row when the view is not a continuous aggregate.</summary>
    internal const string MaterializationFromCatalogSql = @"
SELECT h.schema_name, h.table_name
FROM _timescaledb_catalog.continuous_agg AS ca
JOIN _timescaledb_catalog.hypertable AS h ON h.id = ca.mat_hypertable_id
WHERE ca.user_view_schema = 'collect' AND ca.user_view_name = $1";

    /// <summary>The materialization hypertable of <c>collect.</c><paramref name="view"/> (<see cref="MaterializationFromCatalogSql"/>), or
    /// null when it is not a continuous aggregate. Throws when the catalog cannot be read.</summary>
    internal static async Task<(string Schema, string Name)?> ReadMaterializationFromCatalogAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(MaterializationFromCatalogSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        probe.Parameters.AddWithValue(view);
        await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
        {
            return null;
        }

        return (reader.GetString(0), reader.GetString(1));
    }

    /// <summary>The oldest bucket the materialization <paramref name="mat"/> holds, over every chunk. Null when it holds no row.</summary>
    internal static string MaterializationOldestBucketSql((string Schema, string Name) mat) => $"SELECT min(bucket) FROM \"{mat.Schema}\".\"{mat.Name}\"";

    /// <summary>The upper edge of the materialization's oldest chunk, read from the chunk catalog (no chunk is opened to answer it), or
    /// null when it has no chunk.</summary>
    internal const string MaterializationOldestChunkEndSql = @"
SELECT c.range_end::timestamp
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = $1 AND c.hypertable_name = $2
ORDER BY c.range_start
LIMIT 1";

    /// <summary>The oldest bucket the materialization <paramref name="mat"/> holds below <paramref name="edge"/>, the edge written into the
    /// statement so the planner's chunk exclusion keeps only the chunks below it.</summary>
    internal static string MaterializationOldestBucketBelowSql((string Schema, string Name) mat, DateTime edge)
        => string.Create(CultureInfo.InvariantCulture, $"SELECT min(bucket) FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket < '{edge:yyyy-MM-dd HH:mm:ss.ffffff}'::timestamp");

    /// <summary>
    /// The oldest bucket the materialization <paramref name="mat"/> holds, null when it holds no row. A min(bucket) over the whole
    /// materialization is planned over every chunk, and a session's first plan of it opens and locks each one, which costs more than the
    /// rest of the done copy's pass together on a deep corrected daily. So it reads the oldest chunk's upper edge from the chunk catalog
    /// and the min below that edge, which plans the oldest chunk alone. Chunks do not overlap, so a row in the oldest chunk is the
    /// minimum. An empty oldest chunk falls back to the read over every chunk.
    /// </summary>
    internal static async Task<DateTime?> ReadMaterializationOldestBucketAsync(
        NpgsqlConnection connection, (string Schema, string Name) mat, CancellationToken cancellationToken)
    {
        if (await ScalarAsync(connection, MaterializationOldestChunkEndSql, cancellationToken, mat.Schema, mat.Name) is DateTime edge
            && await ScalarAsync(connection, MaterializationOldestBucketBelowSql(mat, edge), cancellationToken) is DateTime oldest)
        {
            return oldest;
        }

        return await ScalarAsync(connection, MaterializationOldestBucketSql(mat), cancellationToken) as DateTime?;
    }

    /// <summary>True when the materialization <paramref name="mat"/> holds a row at <paramref name="oldest"/> and none below it, so
    /// <paramref name="oldest"/> is its oldest bucket. The bucket is written into the statement, so the planner's chunk exclusion keeps
    /// only the chunk that holds it and any chunk below it.</summary>
    internal static string MaterializationOldestBucketIsSql((string Schema, string Name) mat, DateTime oldest)
    {
        var at = oldest.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);
        var relation = $"\"{mat.Schema}\".\"{mat.Name}\"";
        return $"SELECT EXISTS (SELECT 1 FROM {relation} WHERE bucket = '{at}'::timestamp) AND NOT EXISTS (SELECT 1 FROM {relation} WHERE bucket < '{at}'::timestamp)";
    }

    /// <summary>Is <paramref name="oldest"/> still the oldest bucket the materialization <paramref name="mat"/> holds (null: does it
    /// still hold no row)? One statement when a bucket is given (<see cref="MaterializationOldestBucketIsSql"/>).</summary>
    internal static async Task<bool> MaterializationOldestBucketIsAsync(
        NpgsqlConnection connection, (string Schema, string Name) mat, DateTime? oldest, CancellationToken cancellationToken)
        => oldest is DateTime at
            ? await ScalarAsync(connection, MaterializationOldestBucketIsSql(mat, at), cancellationToken) is true
            : await ReadMaterializationOldestBucketAsync(connection, mat, cancellationToken) is null;

    /// <summary>Did the done copy's last heal check compare the materialization <paramref name="materialization"/>? The done gate checks
    /// the marker's state and day before it and the stamped oldest bucket after it.</summary>
    internal static bool QueryStoreDailyCopyHealIsCurrent(QueryStoreDailyCopyMarker marker, string materialization)
        => string.Equals(marker.HealedMaterialization, materialization, StringComparison.Ordinal);

    private static DateTime CeilDay(DateTime at) => at == at.Date ? at : at.Date.AddDays(1);

    private static async Task<(QueryStoreDailyCopyOutcome Outcome, string? Cause, bool Progressed)> CopyUnderLockAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, QueryStoreDailyCopyMarker? marker, int maxBatches,
        Func<bool>? capSpent, Action<int>? afterBatch, Action<int>? beforeCommit, StrongBox<int>? batchUnderWay, CancellationTokenSource finish,
        TimeSpan finishSpan, CancellationToken cancellationToken, CancellationToken pass, bool longBatch = false)
    {
        if (await ResolveMaterializationAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not { } mat)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the corrected daily has no materialization hypertable", false);
        }

        var materialization = $"\"{mat.Schema}\".\"{mat.Name}\"";
        var identity = MaterializationIdentity(mat);
        if (await ScalarAsync(connection, QueryStoreCorrectedDailyFinalizedSql, cancellationToken) is not true)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the corrected daily is not a finalized aggregate", false);
        }

        if (await ScalarAsync(connection, "SELECT has_table_privilege($1, 'INSERT') AND has_table_privilege($1, 'DELETE')", cancellationToken, materialization) is not true)
        {
            return (QueryStoreDailyCopyOutcome.Refused, "the service role may not insert into and delete from the corrected daily's materialization", false);
        }

        var legacyFirst = await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;

        if (marker is null)
        {
            var (created, refusal) = await NewQueryStoreDailyCopyMarkerAsync(connection, legacyFirst, cancellationToken);
            if (refusal is not null)
            {
                return (QueryStoreDailyCopyOutcome.Refused, refusal, false);
            }

            if (created is null)
            {
                var day = utcNow.Date.Ticks;
                var store = string.Create(CultureInfo.InvariantCulture, $"{connection.Host}:{connection.Port}/{connection.Database}");
                /* Under the copy's lock, so one store's passes do not race on their entry. */
                if (!s_queryStoreDailyCopyEmptyLoggedDay.TryGetValue(store, out var lastLogged) || lastLogged != day)
                {
                    s_queryStoreDailyCopyEmptyLoggedDay[store] = day;
                    logger?.LogInformation(
                        "Query Store corrected daily copy (#10227) waits: the corrected daily {Corrected} holds no day yet, so the copy has no floor and the legacy Query Store hourly keeps refreshing.",
                        QueryStoreStatsCorrectedDailyView);
                }

                return (QueryStoreDailyCopyOutcome.NotDue, null, false);
            }

            marker = created;
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        if (string.Equals(marker.State, QueryStoreDailyCopyMarker.CutPending, StringComparison.Ordinal))
        {
            /* Decision: cut the creation-time [-inf, +inf] invalidation below F first, so no later plain refresh over these days finds an
               entry there and deletes the copied rows. The range holds no corrected row but day D, which it rebuilds from its source.
               Day D guard: when the legacy daily lacks day D the cut stops below it, because the batches below never replace D and its
               source may have aged out, so a refresh over D would delete it with nothing to put back. */
            var cutUpper = marker.Floor;
            if (await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is DateTime dayD && dayD < cutUpper
                && await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} WHERE bucket = $1)", cancellationToken, dayD) is not true)
            {
                cutUpper = dayD;
            }

            if (legacyFirst is DateTime first && first < cutUpper)
            {
                using var cut = new NpgsqlCommand(
                    $"CALL refresh_continuous_aggregate('collect.{QueryStoreStatsCorrectedDailyView}', $1::timestamp, $2::timestamp)", connection)
                { CommandTimeout = SetupTimeoutSeconds };
                cut.Parameters.AddWithValue(first);
                cut.Parameters.AddWithValue(cutUpper);
                await cut.ExecuteNonQueryAsync(cancellationToken);
            }

            marker = marker with { State = QueryStoreDailyCopyMarker.Copying };
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        /* The heal's upper edge. Below F always. On a frozen store with a whole copy also the days in [F, min(the freeze day,
           ceilDay(min(source floor, raw floor)))): the legacy daily holds them and neither the corrected daily's source nor the raw
           table does, so a corrected daily that lost them (dropped and rebuilt) has nothing else to rebuild them from. The edge is
           rounded up to a whole day, so a day the source or the raw table holds only in part (the day their floor falls in) is healed
           from the legacy daily too. Only a day they hold whole is left out. The service rebuilds such a day with corrected values only
           near the clock: the corrected daily's refresh policy covers its window, and the start-path hole walk covers the source's scan
           span (MaterializationHoleScanSpanFor) once the corrected daily holds a later day. An older one stays empty until
           --backfill-rollups refills the source and the corrected daily from the raw table. The freeze day (partial: the legacy hourly
           stopped during it) stays out. With the source empty and raw rows left, the heal above F waits for the source to refill. */
        var healUpper = marker.Floor;
        var frozenAndDone = marker.IsDone && await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false;
        var legacyLastDay = frozenAndDone
            ? await ScalarAsync(connection, $"SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?
            : null;
        DateTime? currentFloor = null;
        if (legacyLastDay is DateTime freezeDay)
        {
            var source = await ReadOldestBucketAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken);
            var raw = await ScalarAsync(connection, "SELECT min(collection_time) FROM collect.query_store_stats", cancellationToken) as DateTime?;
            DateTime? rebuildable;
            if (source is DateTime sourceFloor)
            {
                rebuildable = raw is DateTime rawFloor && rawFloor < sourceFloor ? rawFloor : sourceFloor;
            }
            else
            {
                rebuildable = raw is null ? freezeDay : null;
            }

            if (rebuildable is DateTime bound)
            {
                currentFloor = bound;
                var top = CeilDay(bound) < freezeDay ? CeilDay(bound) : freezeDay;
                healUpper = top > healUpper ? top : healUpper;
            }
        }

        /* #10581: a frozen, whole copy with no boundary_done key whose legacy daily holds no day has nothing to rewrite a boundary day
           from, now or later (a legacy hourly rebuilt with CASCADE, #10343), and no older build cut a day above the floor that a later
           boundary could land on. The key is written now, with the marker's floor, so the done shortcut (which a frozen store with no key
           never takes, below) can fire: with no key the full heal check, CopyDaysAsync included, would run every pass for good. The
           heal stamp is cleared in the same write, so the shortcut waits for a check that reaches the end of its range. No store read is
           added: the frozen check and the legacy daily's last day are the ones the heal's upper edge needs above. */
        if (frozenAndDone && legacyLastDay is null && marker.BoundaryRewritten is null)
        {
            marker = marker with { BoundaryRewritten = marker.Floor, HealedDay = null };
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        /* #10637: a pass that owed the moved one-time day and also cut left the new boundary day owed behind it (the second owed
           slot, below). One owed day is worked at a time, so once the first slot is free the second is moved into it here, with the
           digest the cut that owed it read before it ran, and everything below treats it as any owed boundary day: a pass that cuts
           compares the digest after its cut, a pass that does not compares it against the day as it stands, and the day is rewritten
           from the legacy daily only when the digest changed. The legacy daily is the source of the rewrite, so once it is gone (the
           freeze's later release) the owed day below finds no legacy row for it and is cleared with no rewrite: this rule does
           nothing then. */
        if (marker.IsDone && marker.BoundaryRewrite is null && marker.NewBoundaryRewrite is DateTime nextOwed)
        {
            marker = marker with
            {
                BoundaryRewrite = nextOwed, BoundaryDigest = marker.NewBoundaryDigest, BoundaryMaterialization = marker.NewBoundaryMaterialization,
                NewBoundaryRewrite = null, NewBoundaryDigest = null, NewBoundaryMaterialization = null,
            };
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
        }

        /* Before the heal batches above F: the cut of [legacy first, the heal's upper edge), so a rebuilt corrected daily's
           creation-time invalidation over those days is gone before the healed rows land, and no later plain refresh over them (the
           slice runner's clamp stops at F) deletes them with nothing in the source to put back. */
        /* #10560: the cut refreshes the corrected daily from its source over every day below the heal's upper edge that holds an
           invalidation, and the source's own retention logs one over each range it drops. On an intact corrected daily that recomputed the
           day the source holds in part from what is left of it (a day short of the legacy daily's rows, and a refresh longer than the
           copy's budget, rolled back and run again every pass), and the days the source no longer holds from nothing. So it runs only
           when the heal has a day the corrected daily lacks above F, which is what a rebuilt corrected daily (its creation-time
           invalidation) needs it for. */
        var healMissingAboveFloor = marker.IsDone && healUpper > marker.Floor
            && (await CopyDaysAsync(connection, materialization, marker.Floor, healUpper, onlyMissing: true, 1, cancellationToken)).Count > 0;

        /* #10560: the day just below the heal's upper edge is the day the source or the raw table holds in part. A cut that recomputes it
           leaves it with what is left of the source, and the heal's day list (a day with no row) never comes back to it. A cut changes
           only the ranges that hold an invalidation, so a boundary day with none keeps its corrected rows, whose sums count a twice-seen
           interval once where the legacy daily counts it twice. So the cut reads a digest of the boundary day (its row count and a hash
           of its rows) before and after it, and the day is owed a rewrite from the legacy daily only when the digest changed: a partial
           source can keep every key of the day with smaller sums, so a row count alone would not see it. The owed day is written into
           the marker before the cut and cleared after it when the digest did not change, or by the commit that rewrites it, so a pass
           stopped anywhere between the cut and that commit leaves the rewrite owed to the next pass, whether or not that pass cuts. */
        var boundaryDay = healUpper.AddDays(-1);
        var boundaryInHeal = marker.IsDone && healUpper > marker.Floor && boundaryDay >= marker.Floor;
        var oneTimeDay = boundaryDay;
        var cutRan = false;
        var draining = false;

        /* #10637: the day the one-time rewrite repairs is the boundary day of the older build's last cut, and retention can move the
           boundary between that pass and this first one (the daily copy runs hourly, source retention on its own schedule). A pending
           invalidation for the corrected daily that overlaps [F, the current floor) is the drop that moved it, and the older build's
           last cut cleared every invalidation below its own source floor, so the earliest such start is never above that floor. The day
           before the first whole day the source holds from there is never above the older boundary day, whichever log the entry sits in
           (a refresh of a sibling aggregate moves it, rounded down to the day's start, into the daily's own log, where a midnight floor
           and a mid-day floor read alike, so the day is chosen to be safe for both). The rewrite is never aimed at a day above the
           older boundary: an intact day there holds corrected sums that count a twice-seen interval once, and the legacy daily counts it
           twice. A start below F, or a chunk start below the older floor's day, names a day that is left alone or already holds legacy
           rows, so the damaged day stays unrepaired there and no intact day is touched. With none pending the boundary has not moved.
           The read comes BEFORE the cut, which consumes the pending invalidations over its range, so a pass that also heals a missing
           day aims at the same day. The target is written into the marker as the owed day before a cut (below), so a pass stopped
           between the cut and the commit finds it again. An owed day is the target when it is set with no key, so a deferred rewrite of
           the moved day (the long-batch step) is named by the commit that writes it, and no later pass rewrites a day again. */
        if (boundaryInHeal && marker.BoundaryRewritten is null && marker.BoundaryRewrite is null && currentFloor is DateTime floorNow
            && await ReadEarliestPendingCorrectedDailyInvalidationAsync(connection, marker.Floor, floorNow, cancellationToken) is DateTime movedFrom)
        {
            oneTimeDay = CeilDay(movedFrom).AddDays(-1);
        }

        var oneTimeOwed = oneTimeDay != boundaryDay;
        if (healMissingAboveFloor && legacyFirst is DateTime healFirst && healFirst < healUpper)
        {
            /* #10560 Day D guard for the heal cut: every day in the cut range below the boundary day lies wholly below the source floor,
               and the source's retention logs an invalidation over each range it drops, so the cut recomputes those days from nothing
               and the boundary day from what is left of it. The heal's day list comes from the legacy daily, so a day the corrected daily
               holds and the legacy daily lacks would be left short or empty with nothing to put back. The cut skips those days: it runs
               once per sub-range between them, so every other day still loses its invalidation. #10692: a skipped day is one the legacy
               daily has no row on, and also a mixed day, one where the legacy daily holds some rows and the corrected daily also holds a
               key the legacy daily lacks, since the cut would delete that key and the heal copies back only the legacy daily's keys. A
               skipped day keeps its corrected rows and any invalidation over it. The refresh policy starts DailyRefreshStartOffset back, inside the source's retention, so it
               never reaches a day below the source floor. The hole walk refreshes only buckets the corrected daily lacks, and a skipped
               day holds rows. A slice or repair refresh (RollupBackfill.RefreshAsync) is clamped to ReadQueryStoreDailyRefreshFloorAsync
               (#10626), which is F or the first midnight after the source's partial oldest day when the corrected daily holds a row for
               that day. So a skipped day the source holds in part is not recomputed from its source, and a skipped day at or above F
               that the source holds whole can still be, as it could before the cut ran. A skipped boundary day is not changed, so it
               is not owed. */
            var correctedOnly = await QueryStoreDailyCopyCorrectedOnlyDaysAsync(connection, materialization, healFirst, healUpper, cancellationToken);
            var boundaryKept = correctedOnly.Contains(boundaryDay);
            string? beforeCut = null;
            var owing = marker;
            string? newBeforeCut = null;
            if (oneTimeOwed)
            {
                /* #10637: the moved one-time day is owed in the marker before the cut consumes the invalidation that names it. */
                owing = owing with { BoundaryRewrite = oneTimeDay, BoundaryDigest = null, BoundaryMaterialization = null };

                /* #10637: the same cut recomputes the new boundary day (the day the source holds in part now) from what retention left
                   of it, and the first slot is taken by the one-time day, so the new boundary day is owed in the second slot with the
                   digest it holds before the cut. It is written with the one-time day, before the cut, so a pass stopped anywhere
                   after the cut finds the day and the digest it was cut from. A day the cut did not change reads the same digest after
                   it (cleared below, or by the pass that moves it into the first slot), so an intact day is never rewritten. A day
                   the legacy daily lacks is cleared by the owed-day path with no rewrite. */
                if (boundaryInHeal && !boundaryKept)
                {
                    newBeforeCut = await QueryStoreDailyCopyDayDigestAsync(connection, materialization, boundaryDay, cancellationToken);
                    owing = owing with
                    {
                        NewBoundaryRewrite = boundaryDay, NewBoundaryDigest = newBeforeCut,
                        NewBoundaryMaterialization = newBeforeCut is null ? null : identity,
                    };
                }
            }
            else if (boundaryInHeal && !boundaryKept && marker.BoundaryRewrite is DateTime heldDayOwed && heldDayOwed != boundaryDay)
            {
                /* #10779: the first slot already owes another day, the one-time day an earlier pass that stopped after its owing write and
                   before its settle left there. That pass's detection does not run again while the first slot is set, so this pass reads
                   the boundary day as the one-time day, and writing the boundary day into the first slot would drop the owed day: nothing
                   would rewrite it from the legacy daily. The boundary day is owed in the second slot instead, as the branch above owes
                   it, with the digest it holds before this cut, and the first slot keeps its day for the owed-day step below. A second
                   slot that already holds this day keeps it, and the digest the stopped pass read before its cut is this cut's before
                   digest (when it was read from this materialization). A second slot that holds a different day leaves no slot for the
                   boundary day (one stop and a move of the source floor is enough to get here: the stopped pass owed two days, and the
                   boundary then moved to a third). #10803: that pass drains instead of cutting: it skips the cut and the copy of missing
                   days (a missing day copied with no cut after it would be deleted by a later cut) and ends once the first slot's day is
                   rewritten from the legacy daily (not cleared on its stored digest: the cut that owed it may never have run) or, when
                   that day cannot be rewritten, cleared, and the clear is written, before the pass ends. A slice cursor under way on another day is
                   finished first (the held branch below runs before the first slot's day), so that day's slices run on the draining
                   pass with no cut before them, and when the first slot's day is the cursor's own day the drain moves one slice per
                   pass. The pass after the drain moves the second slot into the first and owes the boundary day in the second, as
                   above. Neither day is dropped and no day is cut without being owed. */
                if (marker.NewBoundaryRewrite is null)
                {
                    newBeforeCut = await QueryStoreDailyCopyDayDigestAsync(connection, materialization, boundaryDay, cancellationToken);
                    owing = owing with
                    {
                        NewBoundaryRewrite = boundaryDay, NewBoundaryDigest = newBeforeCut,
                        NewBoundaryMaterialization = newBeforeCut is null ? null : identity,
                    };
                }
                else if (marker.NewBoundaryRewrite == boundaryDay && marker.NewBoundaryDigest is not null
                    && string.Equals(marker.NewBoundaryMaterialization, identity, StringComparison.Ordinal))
                {
                    newBeforeCut = marker.NewBoundaryDigest;
                }
                else if (marker.NewBoundaryRewrite != boundaryDay)
                {
                    draining = true;
                }
            }
            else if (boundaryInHeal && !boundaryKept && marker.BoundaryRewrite != boundaryDay)
            {
                /* The digest is kept with the owed day, so a pass stopped before the clear below (a cut cancelled while it waits on a
                   lock, a timeout, a shutdown) leaves the next pass the digest to compare against. */
                beforeCut = await QueryStoreDailyCopyDayDigestAsync(connection, materialization, boundaryDay, cancellationToken);
                owing = owing with
                {
                    BoundaryRewrite = boundaryDay, BoundaryDigest = beforeCut, BoundaryMaterialization = beforeCut is null ? null : identity,
                };
            }
            else if (boundaryInHeal && !boundaryKept && marker.BoundaryDigest is not null
                && string.Equals(marker.BoundaryMaterialization, identity, StringComparison.Ordinal))
            {
                /* The boundary day is already owed by a pass that stopped before its clear: the digest that pass read before its cut is
                   this cut's before digest, so a day no cut has changed since is cleared after this one. */
                beforeCut = marker.BoundaryDigest;
            }

            /* #10560: a cut that changes a day whose slices are under way overwrites the slices already committed, and the cursor would
               resume after them. So the held day's digest is read the same way, its cursor is written back to slice 0 before the cut, and
               the cursor is put back after the cut only when the digest did not change. */
            string? heldBeforeCut = null;
            var heldNext = marker.SliceNext;
            if (!draining && marker.SliceDay is DateTime heldDay && heldDay >= healFirst && heldDay < healUpper && marker.SliceNext > 0)
            {
                heldBeforeCut = await QueryStoreDailyCopyDayDigestAsync(connection, materialization, heldDay, cancellationToken);
                owing = owing with { SliceNext = 0 };
            }

            if (owing != marker)
            {
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, owing.Serialize(), cancellationToken);
                marker = owing;
            }

            /* The ranges are whole days (bucket starts), so each covers at least one bucket. A day missing above F is one the legacy
               daily holds, so at least one range is not empty. */
            var cutFrom = healFirst;
            foreach (var kept in draining ? new List<DateTime>() : correctedOnly)
            {
                if (kept > cutFrom)
                {
                    await RefreshCorrectedDailyRangeAsync(connection, cutFrom, kept, cancellationToken);
                }

                cutFrom = kept.AddDays(1);
            }

            if (!draining && cutFrom < healUpper)
            {
                await RefreshCorrectedDailyRangeAsync(connection, cutFrom, healUpper, cancellationToken);
            }

            cutRan = !draining;
            var settled = marker;
            if (beforeCut is not null
                && await QueryStoreDailyCopyDayDigestAsync(connection, materialization, boundaryDay, cancellationToken) == beforeCut)
            {
                settled = settled with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null };
            }

            if (newBeforeCut is not null
                && await QueryStoreDailyCopyDayDigestAsync(connection, materialization, boundaryDay, cancellationToken) == newBeforeCut)
            {
                settled = settled with { NewBoundaryRewrite = null, NewBoundaryDigest = null, NewBoundaryMaterialization = null };
            }

            if (heldBeforeCut is not null && marker.SliceDay is DateTime heldAfter
                && await QueryStoreDailyCopyDayDigestAsync(connection, materialization, heldAfter, cancellationToken) == heldBeforeCut)
            {
                settled = settled with { SliceNext = heldNext };
            }

            if (settled != marker)
            {
                marker = settled;
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
            }
        }

        /* #10560: the owed day is rewritten while the heal's range holds it. Otherwise the boundary day is rewritten only when it holds
           fewer rows than the legacy day (a day an earlier build's cut left short). One count on each side of that one day, bounded by
           the day. Day D guard: a day the legacy daily lacks is never rewritten, since the rewrite would delete it with nothing to put
           back, and an owed day the legacy daily lacks or the range has left is no longer owed. On a pass that did not cut, an owed day
           that still reads the digest its cut read before it ran (same materialization) was never changed by that cut, so it is cleared
           with no rewrite: one digest of that one day. A pass that cut compared its digest after the cut above. */
        DateTime? shortDay = null;

        /* #10803: every write above assigns the marker, so this is the marker as the store holds it. The owed-day step below clears
           the first slot in memory only when its day cannot be rewritten (the range has left it, or the legacy daily lacks it), and a
           draining pass that then has no day to rewrite must write that clear. */
        var persisted = marker;
        if (marker.BoundaryRewrite is DateTime owed)
        {
            if (marker.IsDone && owed >= marker.Floor && owed < healUpper
                && await ScalarAsync(connection, $"SELECT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} WHERE bucket = $1)", cancellationToken, owed) is true)
            {
                /* #10803: a draining pass never cut, so the day reading its stored digest says nothing about the cut that owed it: that
                   cut may never have run. The first slot's day is rewritten from the legacy daily instead. */
                if (!cutRan && !draining && marker.BoundaryDigest is string stored
                    && string.Equals(marker.BoundaryMaterialization, identity, StringComparison.Ordinal)
                    && await QueryStoreDailyCopyDayDigestAsync(connection, materialization, owed, cancellationToken) == stored)
                {
                    marker = marker with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null };
                }
                else
                {
                    shortDay = owed;

                    /* #10637: with no key the owed day is the one-time day (see the read above), so its commit names it. */
                    if (marker.BoundaryRewritten is null)
                    {
                        oneTimeDay = owed;
                    }
                }
            }
            else
            {
                marker = marker with { BoundaryRewrite = null, BoundaryDigest = null, BoundaryMaterialization = null };
            }
        }

        /* #10581: an owed day cleared above with no rewrite does not settle the boundary day, so this runs after it, not instead of it. */
        var legacyHoldsBoundary = false;
        /* #10803: a draining pass leaves the boundary day alone (it is owed in the second slot by the pass after the drain), so the
           one-time rewrite and the short-day check below do not run on it: a first slot cleared with no key would otherwise fall into
           the one-time rewrite and rewrite an intact, uncut boundary day from the legacy daily. */
        if (!draining && shortDay is null && boundaryInHeal && marker.BoundaryRewritten is null)
        {
            /* The rewrite works on a day inside the heal's range only: a day outside it is named in the key with no rewrite. */
            legacyHoldsBoundary = oneTimeDay >= marker.Floor && oneTimeDay < healUpper
                && await ScalarAsync(
                    connection, $"SELECT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} WHERE bucket = $1)", cancellationToken, oneTimeDay) is true;

            /* #10581: the one-time rewrite deletes the whole boundary day and puts back the legacy daily's rows, so a key the corrected
               daily holds on that day and the legacy daily lacks (a legacy refresh that missed a key the source captured) would be
               deleted with nothing to put back. One bounded read of that one day. A day that holds such a key is not rewritten, and the
               key is written as for a legacy gap below: the day keeps what it holds, as it did before the one-time rewrite existed. */
            if (legacyHoldsBoundary
                && await QueryStoreDailyCopyDayHoldsKeyTheLegacyDailyLacksAsync(connection, materialization, oneTimeDay, cancellationToken))
            {
                legacyHoldsBoundary = false;
                logger?.LogInformation(
                    "Query Store corrected daily copy (#10581) leaves the boundary day {Day:yyyy-MM-dd} as it is: it holds a key the legacy daily lacks, and rewriting it from the legacy daily would delete that key.",
                    oneTimeDay);
            }

            if (!legacyHoldsBoundary)
            {
                /* #10581: a frozen store (the heal range exists only on one) whose legacy daily has no row for the boundary day has nothing
                   to rewrite it from, and the frozen legacy daily never gets one. Left unwritten the key would stay null, every pass would
                   skip the done shortcut, and when retention moved the boundary onto an intact day the one-time rewrite would land there
                   and replace that day's corrected rows with the legacy sums, which count a twice-seen interval twice. The key names the
                   boundary day now. The heal stamp is cleared in the same write, so the shortcut waits for a check that reaches the end of
                   its range. The EXISTS above is the one this block already read. */
                marker = marker with { BoundaryRewritten = oneTimeDay, HealedDay = null };
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
            }
        }

        if (legacyHoldsBoundary)
        {
            /* #10581: a marker with no boundary_done key is one an older build wrote, and the boundary day it faces is rewritten once,
               whatever it holds. That older build's cut ran every pass, so it could leave every key of the boundary day with smaller
               sums on the day that was the boundary when the store upgraded, which neither the row count below nor a sum compare can
               tell from a whole day (the legacy and corrected rollups count a twice-seen interval differently). Days fully below the
               source were recomputed from nothing, deleted and refilled from the legacy daily as missing days. The commit that writes the
               day names it in the marker. Once the key exists the boundary day is NOT rewritten on every move: the boundary moves about
               once a UTC day on a frozen store, an intact boundary day holds corrected rows that count a twice-seen interval once (#10560
               above), and the legacy daily counts it twice, so rewriting each day as it passes the boundary would undo #10227's
               correction for the store's whole history. Since #10560 the digest of each cut finds new cut damage, and the owed-day path
               above and the short-day check below handle a moved boundary. A copy whose whole first run was on this build gets the key
               when it completes (the done commit below), so its first boundary day is not rewritten: no older-build cut ever ran on it. */
            shortDay = oneTimeDay;
        }
        else if (!draining && shortDay is null && boundaryInHeal && marker.BoundaryRewrite is null && await QueryStoreDailyCopyDayIsShortAsync(connection, materialization, boundaryDay, cancellationToken))
        {
            shortDay = boundaryDay;
        }

        /* #10580: a long day the copy no longer needs is cleared with no copy, the way an owed boundary day the range has left is cleared
           above (a key that stayed set would stop the hourly pass at that day, make the long-batch step run it every UTC day, and
           keep the heal check's done shortcut from firing). The copy needs the day when it is the owed or short day above, or when the
           day list would hold it: a day the legacy daily holds inside the copy's range (the first copy's next days below the low edge,
           or the heal's range below its upper edge) that the corrected daily lacks, the way the batches below read it. Read here, after the
           cut: a cut over a range that holds an invalidation empties the day, which is what makes a heal owe it. */
        if (marker.LongDay is DateTime owedLongDay)
        {
            var longNeeded = shortDay == owedLongDay;
            if (!longNeeded)
            {
                var rangeFrom = legacyFirst ?? marker.Floor;
                var rangeTo = marker.IsDone ? healUpper : marker.Low;
                var dayFrom = owedLongDay > rangeFrom ? owedLongDay : rangeFrom;
                var dayTo = owedLongDay.AddDays(1) < rangeTo ? owedLongDay.AddDays(1) : rangeTo;

                /* #10649: a long slice of a several-server day is named by the slice cursor, and the day already holds the rows of the
                   slices before it, so the day list below reads it as present. The day is still owed while the cursor names it inside the
                   range. */
                longNeeded = (marker.SliceDay == owedLongDay && dayFrom < dayTo)
                    || (await CopyDaysAsync(connection, materialization, dayFrom, dayTo, onlyMissing: marker.IsDone, 1, cancellationToken)).Count > 0;
            }

            if (!longNeeded)
            {
                marker = marker with { LongDay = null, LongDayFailures = null };
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                logger?.LogInformation(
                    "The Query Store corrected daily copy (#10580) clears {Day:yyyy-MM-dd} from its long-batch marker with no copy: the copy no longer needs that day (the legacy daily lacks it, it lies outside the copy's range, or the corrected daily holds it).",
                    owedLongDay);
            }
        }

        var written = new List<DateTime>();
        var healed = false;

        /* #10560: batches counts days moved (a whole batch, or a day's last slice) against maxBatches, and commits every committed
           transaction (a slice included), so a sliced copy moves as many days a pass as a whole-day one, bounded by the cap. */
        var batches = 0;
        var commits = 0;
        var complete = false;

        /* #10580: the long-batch step has nothing to copy once the marker owes no long day (the check above found the copy no longer
           needs it): it runs no ordinary batch. */
        while (batches < maxBatches && (!longBatch || marker.LongDay is not null))
        {
            /* #10803: a draining pass (see the cut above) ends once the first slot's day is rewritten or cleared. A clear that no
               rewrite follows is written here, or the next pass reads the same two held slots and drains again. */
            if (draining && shortDay is null)
            {
                if (commits == 0 && marker != persisted)
                {
                    await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                }

                break;
            }

            /* The cap stops new batches only: the first batch of a pass always runs, so a pass always moves the copy on. */
            if (commits > 0 && capSpent?.Invoke() == true)
            {
                break;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var firstCopy = !marker.IsDone;
            var upper = firstCopy ? marker.Low : healUpper;

            /* #10560: at 1 day with more than one slice, a batch is one slice of one day. A day whose slices are under way (the marker's
               cursor) is finished first: the heal's day list reads a day with any row as present, so it would never come back to it. The
               first copy's cursor day is always the next day below the low edge, since the low edge moves only with a day's last slice. */
            var sliced = marker.BatchDays == 1 && marker.Slices > 1;
            var slice = 0;
            var rewriteDay = false;
            List<DateTime> days;
            if (sliced && marker.SliceDay is DateTime held && held < upper && held >= (legacyFirst ?? marker.Floor))
            {
                /* #10560: the cursor's slices are in the materialization it names. A corrected daily rebuilt since then (another
                   materialization, or a cursor that names none) holds none of them, so the day starts again at slice 0. */
                days = [held];
                slice = string.Equals(marker.SliceMaterialization, identity, StringComparison.Ordinal) ? marker.SliceNext : 0;

                /* An owed day under way is finished here, so it is not rewritten again from slice 0 after its last slice. */
                if (shortDay == held)
                {
                    shortDay = null;
                }
            }
            else if (longBatch && marker.LongDay is DateTime longOnly)
            {
                /* #10580: the long-batch step copies the long day and nothing else, so it reads no day list (the sort of every eligible
                   day would be thrown away) and does not take the short day. */
                days = [longOnly];
            }
            else if (!firstCopy && shortDay is DateTime shortOne)
            {
                /* The short day goes first, once, and its rewrite clears it: it then holds the legacy daily's rows. First, so a pass the
                   cap or the budget stops leaves the missing days missing, and the next pass cuts and rewrites it again. After the missing
                   days, a stop between them and it would leave a cut day that the next pass (no day missing, so no cut) reads by its row
                   count alone. */
                days = [shortOne];
                shortDay = null;
                rewriteDay = true;
            }
            else
            {
                days = await CopyDaysAsync(connection, materialization, legacyFirst ?? marker.Floor, upper, onlyMissing: !firstCopy, marker.BatchDays, cancellationToken);
            }

            /* #10580: the day the marker owes the long-batch step is left alone by every other pass: it ran out of the copy's budget as one
               server's day, and the hourly pass has no longer budget to give it. This pass stops its batches here, counts no failure and
               leaves the steps after the copy their time. The long-batch step's own pass copies that day and nothing else. */
            /* The long day is a batch of its own wherever it sits in the day list. In another pass the days newer than it go first and
               the list stops at it, so a long day inside a longer batch (the batch size is not 1 when the heal's short day outran the
               budget) is not run on the hourly pass's budget again. The long-batch step goes straight to it: the days before it wait for
               the hourly pass, which is no longer stopped at the long day once its commit clears it. A slice cursor under way on another
               day is finished first, as it is in every pass. */
            if (marker.LongDay is DateTime owedLong)
            {
                var at = days.IndexOf(owedLong);
                if (at > 0)
                {
                    days = days.GetRange(0, at);
                }
                else if (at == 0)
                {
                    days = [owedLong];
                }
            }

            var isLongDay = days.Count == 1 && marker.LongDay is DateTime ownedLong && days[0] == ownedLong;
            if (isLongDay && !longBatch)
            {
                logger?.LogInformation(
                    "The Query Store corrected daily copy (#10580) leaves {Day:yyyy-MM-dd} to the long-batch step: it cannot be cut smaller and outran the copy's budget. This pass counts no failure for it.",
                    days[0]);
                break;
            }

            /* #10580: the first copy's low edge moves to the long day only when no day between the edge and it is left to copy. A legacy
               backfill since the day was deferred can add one, and a low edge moved past it would leave that day out of the copy for
               good. The step then copies the long day alone and leaves the edge where it is: the hourly pass copies the gap days, and
               the long day is listed again below them. */
            var lowMoves = firstCopy;
            if (firstCopy && longBatch && isLongDay)
            {
                lowMoves = (await CopyDaysAsync(connection, materialization, days[0].AddDays(1), upper, onlyMissing: false, 1, cancellationToken)).Count == 0;
                if (!lowMoves)
                {
                    logger?.LogInformation(
                        "The Query Store corrected daily copy's long-batch step (#10580) copies {Day:yyyy-MM-dd} alone and leaves the low edge where it is: days between the edge and it are still to copy.",
                        days[0]);
                }
            }

            (int? From, int? To) range = (null, null);
            var lastSlice = true;
            if (sliced && days.Count == 1)
            {
                var ranges = QueryStoreDailyCopyServerRanges(await QueryStoreDailyCopyServerIdsAsync(connection, days[0], cancellationToken), marker.Slices);
                slice = slice < ranges.Count ? slice : 0;
                range = ranges[slice];
                lastSlice = slice + 1 >= ranges.Count;
            }

            if (days.Count == 0)
            {
                /* #10560: no day is left, so a slice cursor still in the marker names a day outside the range (the legacy daily's
                   first day or the heal's upper edge moved past it). It is cleared with the write below or the heal stamp, or the done
                   shortcut, which needs no day under way, would never fire again. */
                marker = marker with { SliceDay = null, SliceNext = 0 };
                if (firstCopy)
                {
                    /* Zero batches (legacy daily empty, or wholly at or above F) and the last batch both end here: the copy is whole. The
                       chunks of [Low, F) are analyzed after the batches and stay pending in the marker until that ANALYZE has finished. */
                    /* #10581: the commit that completes the copy on this build names the marker's floor as the boundary day's rewrite, so the
                       heal never rewrites an intact boundary day from the legacy daily. A heal cut needs a done marker, so none can have run
                       before this commit, on any build, and a copy an older build began and this build finishes has nothing to repair
                       either. A done marker an older build wrote carries no key and still gets its one rewrite. */
                    marker = marker with
                    {
                        State = QueryStoreDailyCopyMarker.Done,
                        BoundaryRewritten = marker.BoundaryRewritten ?? marker.Floor,
                        AnalyzeFrom = marker.Low < marker.Floor ? marker.Low : null,
                        AnalyzeCut = null,
                        AnalyzeCutMaterialization = null,
                    };
                    await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                    logger?.LogInformation(
                        "Query Store corrected daily copy (#10227) is whole below {Floor:yyyy-MM-dd}: the corrected daily now reaches as far back as the legacy daily.",
                        marker.Floor);
                }

                /* The whole range was checked: only now may the heal stamp say so. */
                complete = true;
                break;
            }

            var low = days[^1];
            if (batchUnderWay is not null)
            {
                batchUnderWay.Value = days.Count;
            }

            var markerBeforeBatch = marker;
            try
            {
                await using (var tx = await connection.BeginTransactionAsync(cancellationToken))
                {
                    /* #10429: the DELETE and the INSERT below touch compressed chunks of the materialization, and TimescaleDB stops a DML
                       transaction at 100000 decompressed tuples (53400, which Npgsql answers by closing the connection). A store whose
                       corrected daily holds compressed chunks past that limit was refused on every pass, so the copy never finished and
                       the legacy hourly never froze. Lifted for this transaction only (the setting reverts at COMMIT or ROLLBACK), the way the
                       slice repair lifts it per transaction (the retention purge's fallback DELETE lifts it for its own dedicated connection
                       instead): the batch is bounded by BatchDays and by the copy's
                       budget, which halves the batch when it runs out. Guarded: the setting arrived in TimescaleDB 2.14, and set_config
                       on a store without it would raise 42704 on every batch. */
                    using (var lift = new NpgsqlCommand(LiftDecompressionLimitForTransactionSql, connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                    {
                        await lift.ExecuteNonQueryAsync(cancellationToken);
                    }

                    /* Day D guard: only days the legacy daily holds are deleted, because the list comes from the legacy daily. A slice deletes
                       and inserts its own server range only, and the ranges of a day cover every server id, so the day's slices together
                       delete every row of the day (day D's partial rows included) and never a slice committed before them. */
                    var ofSlice = QueryStoreDailyCopyServerRangeSql(range);

                    /* #10581: a heal batch of one day (the short or owed day) deletes only the rows whose key the legacy daily holds on
                       that day, and the insert below puts those keys back from it. A row whose key the legacy daily lacks (a key the
                       source captured and a legacy refresh missed) has nothing to be put back from, so it stays: a day with legacy keys
                       A and B and corrected keys A, B and C ends with A, B and C. The key is the corrected daily's group-by columns,
                       compared as row text so a NULL module name matches and the join still hashes. The first copy's day D keeps the
                       whole-day delete, and so does every other heal batch: its days hold no row, so there is nothing to keep. */
                    var keepsCorrectedOnly = !firstCopy && days.Count == 1;
                    var deleteSql = keepsCorrectedOnly
                        ? $"DELETE FROM {materialization} AS m WHERE m.bucket = ANY($1){ofSlice} AND EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} AS l "
                            + "WHERE l.bucket = m.bucket AND ROW(l.server_id, l.server_name, l.database_name, l.module_name, l.query_hash)::text "
                            + "= ROW(m.server_id, m.server_name, m.database_name, m.module_name, m.query_hash)::text)"
                        : $"DELETE FROM {materialization} WHERE bucket = ANY($1){ofSlice}";
                    using (var delete = new NpgsqlCommand(deleteSql, connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                    {
                        delete.Parameters.AddWithValue(days.ToArray());
                        await delete.ExecuteNonQueryAsync(cancellationToken);
                    }

                    int inserted;
                    using (var insert = new NpgsqlCommand(
                        $"INSERT INTO {materialization} ({QueryStoreDailyCopyColumns}) SELECT {QueryStoreDailyCopyColumns} FROM collect.{QueryStoreStatsDailyView} WHERE bucket = ANY($1){ofSlice}",
                        connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                    {
                        insert.Parameters.AddWithValue(days.ToArray());
                        inserted = await insert.ExecuteNonQueryAsync(cancellationToken);
                    }

                    beforeCommit?.Invoke(inserted);
                    cancellationToken.ThrowIfCancellationRequested();

                    /* #10560: the commit that finishes an owed boundary day clears it, in the same transaction. */
                    var owedDone = lastSlice && marker.BoundaryRewrite is DateTime owedDay && days.Contains(owedDay);

                    /* #10581: the commit that writes the boundary day from the legacy daily names it in the marker, in the same transaction. */
                    /* #10637: the day named is the one-time day, which is not the boundary day when retention moved the boundary before
                       the first heal pass. A deferred owed or long rewrite of that day is named by the commit that finally writes it. */
                    var boundaryNamed = boundaryInHeal && !firstCopy && lastSlice && days.Contains(oneTimeDay);
                    DateTime? rewritten = boundaryNamed ? oneTimeDay : marker.BoundaryRewritten;

                    /* #10581: a commit that sets the key from null also clears the heal stamp. On the day a store upgrades the stamp is the
                       older build's (HealedDay == today), and a pass stopped by the budget after this commit does not stamp, so the next
                       pass that day would pass every shortcut condition and leave a day above the stamp's floor that this pass did not
                       reach empty until the next UTC day. A cleared stamp waits for a check that reaches the end of its range. */
                    DateTime? healedDay = boundaryNamed && marker.BoundaryRewritten is null ? null : marker.HealedDay;
                    if (sliced)
                    {
                        /* The cursor and the low edge move with the slice, in its transaction: the last slice of a day clears the cursor and
                           (on the first copy) moves the low edge to that day. */
                        marker = !lastSlice
                            ? marker with
                            {
                                SliceDay = low, SliceNext = slice + 1, SliceMaterialization = identity,
                                /* #10649: a committed long slice clears the long day, so the hourly pass carries on with the next slice. */
                                LongDay = isLongDay ? null : marker.LongDay,
                                LongDayFailures = isLongDay ? null : marker.LongDayFailures,
                            }
                            : marker with
                            {
                                SliceDay = null, SliceNext = 0, SliceMaterialization = null, Low = lowMoves ? low : marker.Low,
                                BoundaryRewrite = owedDone ? null : marker.BoundaryRewrite,
                                BoundaryDigest = owedDone ? null : marker.BoundaryDigest,
                                BoundaryMaterialization = owedDone ? null : marker.BoundaryMaterialization,
                                BoundaryRewritten = rewritten,
                                HealedDay = healedDay,
                                LongDay = isLongDay ? null : marker.LongDay,
                                LongDayFailures = isLongDay ? null : marker.LongDayFailures,
                            };
                        await WriteQueryStoreDailyCopyStateAsync(connection, tx, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                    }
                    else if (firstCopy || owedDone || isLongDay || boundaryNamed)
                    {
                        marker = marker with
                        {
                            Low = lowMoves ? low : marker.Low,
                            BoundaryRewritten = rewritten,
                            HealedDay = healedDay,
                            BoundaryRewrite = owedDone ? null : marker.BoundaryRewrite,
                            BoundaryDigest = owedDone ? null : marker.BoundaryDigest,
                            BoundaryMaterialization = owedDone ? null : marker.BoundaryMaterialization,
                            LongDay = isLongDay ? null : marker.LongDay,
                            LongDayFailures = isLongDay ? null : marker.LongDayFailures,
                        };
                        await WriteQueryStoreDailyCopyStateAsync(connection, tx, QueryStoreDailyCopyKey, marker.Serialize(), cancellationToken);
                    }

                    await tx.CommitAsync(cancellationToken);
                }
            }
            catch (OperationCanceledException) when (!longBatch && days.Count == 1 && cancellationToken.IsCancellationRequested && !pass.IsCancellationRequested)
            {
                /* #10580: the copy's budget ran out under a 1-day batch, and its transaction is rolled back. A day of one server cannot be
                   cut into more slices, so a longer pass of the same batch takes the same time again and fails the same way, on every
                   pass, with the ERROR after the third. Such a day is marked in the marker and left to the long-batch step, on a
                   budget of its own outside this pass, and this pass counts no failure for it. A day of several servers is cut into more
                   slices by the step-down the cancel reaches, as before, until a batch cannot be cut smaller (#10649): a slice whose
                   own server range holds one server, or any slice once the marker is at the most slices. That slice goes to the long-batch
                   step too, and the marker's cursor names it (the long day is the cursor's day, and the cursor's next slice is the long
                   one), so no new field is needed. When the recovery's server read or its marker write fails, the cancel falls through to the
                   step-down instead (the catch below). The in-memory marker goes back to what the rolled-back
                   transaction started from, so the work after the batches never writes the day's uncommitted low edge. */
                marker = markerBeforeBatch;
                var oneServer = false;
                var severalServers = false;
                var sliceCount = 1;

                /* #10953: the budget's cancel can leave the connection broken, which would fail the server read and the marker write below.
                   The reopen takes the copy's lock on the new session (the old backend held it), so this marker write, the pass record and
                   the finish work after the break run under the lock as before, and the finally below unlocks it. A reopen that fails, or
                   a lock that is not had, has logged once and skips the read and the write: the cancel falls through to the step-down.
                   After a failed lock the new session holds none, and the finally's unlock then only draws a server notice. */
                var reopened = await ReopenAfterBudgetCutAsync(connection, logger, pass);
                if (reopened)
                {
                    using (var shortWait = AfterCutTimeout(pass))
                    {
                        try
                        {
                            var dayServers = await QueryStoreDailyCopyServerIdsAsync(connection, days[0], shortWait.Token);
                            var inSlice = dayServers.Count(id => (range.From is not int lo || id >= lo) && (range.To is not int hi || id < hi));
                            sliceCount = QueryStoreDailyCopyServerRanges(dayServers, marker.Slices).Count;
                            severalServers = dayServers.Count > 1;
                            oneServer = sliced ? inSlice <= 1 || marker.Slices >= QueryStoreDailyCopyMaxSlices : dayServers.Count <= 1;
                            if (oneServer)
                            {
                                /* #10580: a short or one-time rewrite day that is deferred is owed its rewrite in the same write. Without it the
                                   day holds rows, so once retention moves the heal's edge past it the long-batch step reads it as present, needs
                                   no copy and clears it, and no later pass revisits a day with a row: it stays short for good. The owed day is
                                   rewritten while the heal's range holds it, which is what keeps the long day needed until then. A day that
                                   is already owed keeps the digest its cut stored. */
                                marker = marker with { LongDay = days[0], LongDayFailures = null };

                                /* #10649: a slice of a several-server day is named by the cursor. A day of one server has one slice, which is the
                                   whole day, so its marker names none, as before. */
                                if (sliced && dayServers.Count > 1)
                                {
                                    marker = marker with { SliceDay = days[0], SliceNext = slice, SliceMaterialization = identity };
                                }

                                if (rewriteDay && marker.BoundaryRewrite is null)
                                {
                                    marker = marker with { BoundaryRewrite = days[0], BoundaryDigest = null, BoundaryMaterialization = null };
                                }

                                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, marker.Serialize(), shortWait.Token);
                            }
                        }
                        catch (Exception) when (!pass.IsCancellationRequested)
                        {
                            /* The server read or the marker write failed (or its short timeout ran out): the cancel is the step-down's, as before. */
                            marker = markerBeforeBatch;
                            oneServer = false;
                        }
                    }
                }

                if (!oneServer)
                {
                    throw;
                }

                if (batchUnderWay is not null)
                {
                    batchUnderWay.Value = 0;
                }

                /* #10704: the cursor above is written only for a several-server day, so the slice sentence is too. A one-server day that
                   carries slicing over has one slice, which is the whole day. */
                if (sliced && severalServers)
                {
                    logger?.LogInformation(
                        "The Query Store corrected daily copy (#10580) leaves {Day:yyyy-MM-dd} to the long-batch step: its slice {Slice} of {SliceCount} cannot be cut smaller, and it outran the copy's budget. This pass counts no failure for it.",
                        days[0], slice + 1, sliceCount);
                }
                else
                {
                    logger?.LogInformation(
                        "The Query Store corrected daily copy (#10580) leaves {Day:yyyy-MM-dd} to the long-batch step: it holds one server's rows, so it cannot be cut into smaller slices, and it outran the copy's budget. This pass counts no failure for it.",
                        days[0]);
                }
                break;
            }

            if (batchUnderWay is not null)
            {
                batchUnderWay.Value = 0;
            }

            written.AddRange(days);
            healed |= !firstCopy;
            commits++;
            if (!sliced || lastSlice)
            {
                batches++;
            }

            /* #10580: in the long-batch step's pass the callback answers only for the long day's own commit: a slice cursor finished on
               another day first is an ordinary batch, and the step must not read it as the day copied. */
            if (!longBatch || isLongDay)
            {
                afterBatch?.Invoke(commits);
            }

            /* #10580: the long-batch step's pass ends with the long day's commit (a slice cursor under way on another day is finished
               first, an ordinary batch of the same pass). #10649: a long slice of a several-server day is one batch of its own, so the
               step ends with it, and the hourly pass copies the slices after it. */
            if (longBatch && isLongDay)
            {
                break;
            }
        }

        /* The work after the batches runs on the finish budget (QueryStoreDailyCopyFinishBudget, linked to the pass's): the batches are
           committed, a cancel of the copy's budget here is not a batch that outran it, and the steps after the copy keep the rest of the
           pass. Each pass analyzes the chunks it wrote outside the pending range. A whole copy with chunks of [AnalyzeFrom, F) pending
           analyzes them oldest first, and the marker keeps the edge of the first chunk the budget left, so a later pass finishes the
           rest; the done shortcut does not fire while any is pending. */
        StartFinishBudget(finish, finishSpan);
        var progressed = commits > 0;
        var outside = written.Where(d => marker.AnalyzeFrom is not DateTime from || d < from || d >= marker.Floor).ToList();
        if (outside.Count > 0 && !await RunOnFinishBudgetAsync(() => AnalyzeQueryStoreDailyCopyChunksAsync(connection, mat, outside, finish.Token), finish, pass))
        {
            return (healed ? QueryStoreDailyCopyOutcome.Healed : marker.IsDone ? QueryStoreDailyCopyOutcome.Done : QueryStoreDailyCopyOutcome.Copying, null, progressed);
        }

        var skippedLast = false;
        if (marker.IsDone && marker.AnalyzeFrom is DateTime pendingFrom)
        {
            var range = await AnalyzeQueryStoreDailyCopyRangeAsync(connection, mat, pendingFrom, marker.Floor, finish.Token, pass);
            var left = range.Left;
            progressed |= left != pendingFrom;
            var cutStart = range.CutIn is null ? null : range.CutStart;

            /* A chunk whose own ANALYZE was cut on the pass before (the marker's AnalyzeCut, in this materialization) and is cut again on
               this one does not fit the finish budget, and keeping it pending would cost every later pass the lock, the whole heal check
               and the finish budget, with no end. So that chunk is skipped (autovacuum keeps its statistics) and the pending range moves
               to its upper edge: the chunks after it are analyzed on later passes. */
            var skipped = cutStart is DateTime again && marker.AnalyzeCut == again
                && string.Equals(marker.AnalyzeCutMaterialization, identity, StringComparison.Ordinal)
                && range.CutEnd is not null;
            if (skipped)
            {
                var next = range.CutEnd!.Value;
                left = next < marker.Floor ? next : null;
                skippedLast = left is null;
                cutStart = null;
                progressed = true;
            }

            marker = marker with
            {
                AnalyzeFrom = left,
                AnalyzeCut = left is null ? null : cutStart,
                AnalyzeCutMaterialization = left is null || cutStart is null ? null : identity,
            };

            using (var shortWait = AfterCutTimeout(pass))
            {
                var current = marker;
                if (!await RunOnFinishBudgetAsync(
                    () => WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, current.Serialize(), shortWait.Token), shortWait, pass))
                {
                    logger?.LogInformation("The Query Store corrected daily copy (#10227) could not write where its ANALYZE of the copied chunks stopped within {Seconds:F0} s: the next pass starts where this one did.",
                        QueryStoreDailyCopyAfterCutTimeout.TotalSeconds);
                    return (healed ? QueryStoreDailyCopyOutcome.Healed : QueryStoreDailyCopyOutcome.Done, null, progressed);
                }
            }

            /* The skip is logged once its marker is written: a write the short timeout cuts leaves the cut recorded as it was, so the
               next pass skips the chunk again and logs it then. */
            if (skipped && left is DateTime rest)
            {
                logger?.LogWarning(
                    "The Query Store corrected daily copy (#10227) could not analyze the chunk {Chunk} within its finish budget on two passes in a row, so it skips that chunk: autovacuum covers its statistics. The copied chunks from {From:yyyy-MM-dd} to {Floor:yyyy-MM-dd} are analyzed on later passes.",
                    range.CutIn, rest, marker.Floor);
            }
            else if (skipped)
            {
                logger?.LogWarning(
                    "The Query Store corrected daily copy (#10227) could not analyze the chunk {Chunk} within its finish budget on two passes in a row, so it skips that chunk: autovacuum covers its statistics. It was the last copied chunk left to analyze.",
                    range.CutIn);
            }

            /* A cut written into the marker moved the copy on (the next cut in that chunk skips it), so the pass is recorded on the
               short timeout too once the finish budget is spent. */
            progressed |= marker.AnalyzeCut is not null;

            if (left is not null)
            {
                if (!skipped)
                {
                    logger?.LogInformation(
                        "The Query Store corrected daily copy (#10227) ran out of its finish budget (or a lock wait) while it analyzed the copied chunks: the chunks from {From:yyyy-MM-dd} to {Floor:yyyy-MM-dd} are analyzed on a later pass.",
                        left, marker.Floor);
                }

                return (healed ? QueryStoreDailyCopyOutcome.Healed : QueryStoreDailyCopyOutcome.Done, null, progressed);
            }
        }

        async Task StampAsync(CancellationToken token)
        {
            var stamped = marker with
            {
                HealedMaterialization = MaterializationIdentity(mat),
                HealedFloor = await ReadMaterializationOldestBucketAsync(connection, mat, token),
                HealedDay = utcNow.Date,
            };
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, stamped.Serialize(), token);
        }

        /* What this heal check compared, so the passes after it skip the check until the corrected daily changes or the day turns.
           Only a check that reached the end of its range stamps: a pass stopped by maxBatches or the cap leaves the stamp as it was, so
           the next pass checks again. The stamp runs on the finish budget, or on a short timeout of its own after the last pending chunk
           was skipped (the budget is spent by then, and that pass's point is that the next one skips the check). */
        if (marker.IsDone && complete && skippedLast)
        {
            using var shortWait = AfterCutTimeout(pass);
            if (!await RunOnFinishBudgetAsync(() => StampAsync(shortWait.Token), shortWait, pass))
            {
                logger?.LogInformation("The Query Store corrected daily copy (#10227) could not stamp its heal check within its {Seconds:F0} s write timeout: the stamp waits for the next pass.",
                    QueryStoreDailyCopyAfterCutTimeout.TotalSeconds);
            }
        }
        else if (marker.IsDone && complete && !finish.IsCancellationRequested)
        {
            await RunOnFinishBudgetAsync(() => StampAsync(finish.Token), finish, pass);
        }

        return (healed ? QueryStoreDailyCopyOutcome.Healed : marker.IsDone ? QueryStoreDailyCopyOutcome.Done : QueryStoreDailyCopyOutcome.Copying, null, progressed);
    }

    /// <summary>The first marker: F is the stitch boundary of the corrected daily against the legacy daily (the corrected daily's first
    /// whole day). On a store already frozen (the legacy hourly's policy detached and the freeze latch written), the marker was lost: F
    /// is no lower than the day the corrected daily's source starts, and
    /// the copy starts done, so only days the materialization lacks are copied; with no source to read that day from, F cannot be read
    /// back and the copy refuses (the cause names it). No marker and no refusal when the corrected daily is empty.</summary>
    private static async Task<(QueryStoreDailyCopyMarker? Marker, string? Refusal)> NewQueryStoreDailyCopyMarkerAsync(
        NpgsqlConnection connection, DateTime? legacyFirst, CancellationToken cancellationToken)
    {
        if (await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not DateTime d)
        {
            return (null, null);
        }

        var hourly = await ReadOldestBucketAsync(connection, QueryStoreStatsCorrectedHourlyView, cancellationToken) ?? d.AddDays(1);
        var legacyLast = await ScalarAsync(connection, $"SELECT max(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;
        var floor = RollupCoverage.DailyStitchBoundary(d, hourly, legacyLast);

        /* A detached policy with no latch was never frozen (a policy add that failed, or an operator who removed it): the legacy daily
           is still whole, so the copy starts from the cut like any first copy. */
        if (await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) == false
            && await ReadLegacyQueryStoreFreezeLatchAsync(connection, cancellationToken))
        {
            if (await ReadOldestBucketAsync(connection, QueryStoreStatsIntervalHourlyView, cancellationToken) is not DateTime source)
            {
                return (null, "the copy's marker is lost on a frozen store and the corrected daily's source is empty, so its floor cannot be read back; "
                    + "nothing is copied until the source holds a day");
            }

            var sourceDay = source == source.Date ? source : source.Date.AddDays(1);
            floor = sourceDay > floor ? sourceDay : floor;
            return (new QueryStoreDailyCopyMarker(floor, legacyFirst ?? floor, legacyFirst ?? floor, QueryStoreDailyCopyMarker.Done), null);
        }

        return (new QueryStoreDailyCopyMarker(floor, legacyFirst ?? floor, floor, QueryStoreDailyCopyMarker.CutPending), null);
    }

    /// <summary>The distinct server ids of the legacy daily's day <paramref name="day"/>, in order (#10560). server_id is the legacy
    /// materialization's compression segmentby, so a compressed chunk answers from its segment column.</summary>
    private static async Task<List<int>> QueryStoreDailyCopyServerIdsAsync(NpgsqlConnection connection, DateTime day, CancellationToken cancellationToken)
    {
        var ids = new List<int>();
        using var command = new NpgsqlCommand(
            $"SELECT DISTINCT server_id FROM collect.{QueryStoreStatsDailyView} WHERE bucket = $1 ORDER BY server_id", connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(day);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    /// <summary>Does the corrected daily's materialization hold fewer rows on <paramref name="day"/> than the legacy daily (#10560)? The
    /// day is written into the statement, so each side plans the chunk that holds it alone, and the compressed batches outside the day
    /// are left by their bucket bounds.</summary>
    private static async Task<bool> QueryStoreDailyCopyDayIsShortAsync(
        NpgsqlConnection connection, string materialization, DateTime day, CancellationToken cancellationToken)
    {
        var at = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection,
            $"SELECT (SELECT count(*) FROM {materialization} WHERE bucket = '{at}'::timestamp) < (SELECT count(*) FROM collect.{QueryStoreStatsDailyView} WHERE bucket = '{at}'::timestamp)",
            cancellationToken) is true;
    }

    /// <summary>Does the corrected daily's materialization hold a key on <paramref name="day"/> that the legacy daily lacks (#10581)? The
    /// key is the corrected daily's group-by columns, which the legacy daily groups by too, compared NULL-safe. The day is written into
    /// the statement, so each side plans the chunk that holds it alone.</summary>
    private static async Task<bool> QueryStoreDailyCopyDayHoldsKeyTheLegacyDailyLacksAsync(
        NpgsqlConnection connection, string materialization, DateTime day, CancellationToken cancellationToken)
    {
        var at = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection,
            $"SELECT EXISTS (SELECT 1 FROM {materialization} AS m WHERE m.bucket = '{at}'::timestamp AND NOT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} AS l "
            + $"WHERE l.bucket = '{at}'::timestamp AND l.server_id IS NOT DISTINCT FROM m.server_id AND l.server_name IS NOT DISTINCT FROM m.server_name "
            + "AND l.database_name IS NOT DISTINCT FROM m.database_name AND l.module_name IS NOT DISTINCT FROM m.module_name AND l.query_hash IS NOT DISTINCT FROM m.query_hash))",
            cancellationToken) is true;
    }

    /// <summary>The start of the earliest invalidation still pending for the corrected daily that overlaps [<paramref name="from"/>,
    /// <paramref name="below"/>) (#10637), or null when none does. An entry overlaps when it ends at or after <paramref name="from"/>
    /// and starts below <paramref name="below"/>, so a drop that starts below <paramref name="from"/> and runs into the range is found.
    /// Its start is returned as it is, never raised to <paramref name="from"/>: the day of a start below F lies outside the heal's
    /// range, and a raise could land above the older boundary day. Both logs are read, since a source drop stays in the hypertable
    /// log until a refresh moves it to the materialization log, and a refresh over part of it leaves the rest in the second.</summary>
    private static async Task<DateTime?> ReadEarliestPendingCorrectedDailyInvalidationAsync(
        NpgsqlConnection connection, DateTime from, DateTime below, CancellationToken cancellationToken)
    {
        var micros = await ScalarAsync(connection, $@"
SELECT min(i.lo)
FROM (SELECT g.lowest_modified_value AS lo, g.greatest_modified_value AS hi
      FROM _timescaledb_catalog.continuous_aggs_materialization_invalidation_log AS g
      JOIN _timescaledb_catalog.continuous_agg AS k ON g.materialization_id = k.mat_hypertable_id
      WHERE k.user_view_schema = 'collect' AND k.user_view_name = '{QueryStoreStatsCorrectedDailyView}'
      UNION ALL
      SELECT g.lowest_modified_value, g.greatest_modified_value
      FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log AS g
      JOIN _timescaledb_catalog.continuous_agg AS k ON g.hypertable_id = k.raw_hypertable_id
      WHERE k.user_view_schema = 'collect' AND k.user_view_name = '{QueryStoreStatsCorrectedDailyView}') AS i
WHERE i.hi >= (extract(epoch FROM $1::timestamp) * 1000000)::bigint
  AND i.lo < (extract(epoch FROM $2::timestamp) * 1000000)::bigint", cancellationToken, from, below);
        return micros is long us ? new DateTime(DateTime.UnixEpoch.Ticks + (us * 10), DateTimeKind.Unspecified) : null;
    }

    /// <summary>The digest of the corrected daily's materialization on <paramref name="day"/> (#10560): its row count and the sum of a
    /// 64-bit hash of each row's text, so a day whose rows changed in any column reads another digest. The day is written into the
    /// statement, so it plans the chunk that holds it alone.</summary>
    private static async Task<string?> QueryStoreDailyCopyDayDigestAsync(
        NpgsqlConnection connection, string materialization, DateTime day, CancellationToken cancellationToken)
    {
        var at = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection,
            $"SELECT count(*)::text || '/' || coalesce(sum(hashtextextended(m::text, 0)::numeric), 0)::text FROM {materialization} AS m WHERE m.bucket = '{at}'::timestamp",
            cancellationToken) as string;
    }

    /// <summary>The days in [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) on which the corrected daily's materialization
    /// <paramref name="materialization"/> holds a key the legacy daily lacks, oldest first (#10560, #10692): a day the legacy daily has no
    /// row on, or a mixed day where some corrected row has no legacy row of the same key. The key is the corrected daily's group-by
    /// columns. It is compared as row text, the comparison the #10581 heal delete makes: a NULL renders as an empty field and an empty
    /// string as "", so the comparison is NULL-safe and the anti join can hash. Five <c>IS NOT DISTINCT FROM</c> terms have no hash or
    /// index to serve them, so a day whose keys all match (the common case) planned as a nested loop anti join over a materialized
    /// day of the chunk, which on a large store ran past <see cref="SetupTimeoutSeconds"/> on every pass (#10692). A skip scan over
    /// the materialization's bucket index (one probe per day it holds in the range), then per such day a hash anti join of that day's
    /// corrected rows against that day's legacy rows that stops at the first corrected row with no legacy key, so the read is bounded
    /// by the days of the range.</summary>
    internal static string QueryStoreDailyCopyCorrectedOnlyDaysSql(string materialization) => $@"
WITH RECURSIVE d(day) AS (
    SELECT (SELECT min(m.bucket) FROM {materialization} AS m WHERE m.bucket >= $1 AND m.bucket < $2)
    UNION ALL
    SELECT (SELECT min(m.bucket) FROM {materialization} AS m WHERE m.bucket > d.day AND m.bucket < $2)
    FROM d WHERE d.day IS NOT NULL
)
SELECT d.day FROM d
WHERE d.day IS NOT NULL
AND EXISTS (
    SELECT 1 FROM {materialization} AS m
    WHERE m.bucket = d.day AND m.bucket >= $1 AND m.bucket < $2
    AND NOT EXISTS (
        SELECT 1 FROM collect.{QueryStoreStatsDailyView} AS l
        WHERE l.bucket = d.day
        AND ROW(l.server_id, l.server_name, l.database_name, l.module_name, l.query_hash)::text
          = ROW(m.server_id, m.server_name, m.database_name, m.module_name, m.query_hash)::text))
ORDER BY d.day";

    internal static async Task<List<DateTime>> QueryStoreDailyCopyCorrectedOnlyDaysAsync(
        NpgsqlConnection connection, string materialization, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var days = new List<DateTime>();
        using var command = new NpgsqlCommand(QueryStoreDailyCopyCorrectedOnlyDaysSql(materialization), connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(fromUtc);
        command.Parameters.AddWithValue(toUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>The heal cut over [<paramref name="fromUtc"/>, <paramref name="toUtc"/>): a refresh of the corrected daily over that range.</summary>
    private static async Task RefreshCorrectedDailyRangeAsync(NpgsqlConnection connection, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        using var cut = new NpgsqlCommand(
            $"CALL refresh_continuous_aggregate('collect.{QueryStoreStatsCorrectedDailyView}', $1::timestamp, $2::timestamp)", connection)
        { CommandTimeout = SetupTimeoutSeconds };
        cut.Parameters.AddWithValue(fromUtc);
        cut.Parameters.AddWithValue(toUtc);
        await cut.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<List<DateTime>> CopyDaysAsync(
        NpgsqlConnection connection, string materialization, DateTime fromUtc, DateTime toUtc, bool onlyMissing, int batchDays, CancellationToken cancellationToken)
    {
        var days = new List<DateTime>();
        if (fromUtc >= toUtc)
        {
            return days;
        }

        using var command = new NpgsqlCommand(QueryStoreDailyCopyDaysSql(materialization, onlyMissing), connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(fromUtc);
        command.Parameters.AddWithValue(toUtc);
        command.Parameters.AddWithValue(batchDays);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>Starts the finish budget: <see cref="Timeout.InfiniteTimeSpan"/> is no budget (only the pass's token cuts the work), and
    /// any other budget of zero or less cancels it at once.</summary>
    private static void StartFinishBudget(CancellationTokenSource finish, TimeSpan budget)
    {
        if (budget == Timeout.InfiniteTimeSpan)
        {
            return;
        }

        if (budget <= TimeSpan.Zero)
        {
            finish.Cancel();
        }
        else
        {
            finish.CancelAfter(budget);
        }
    }

    /// <summary>A short timeout (<see cref="QueryStoreDailyCopyAfterCutTimeout"/>) for one write after the finish budget is spent, linked
    /// to the pass's token, so a shutdown still stops it.</summary>
    private static CancellationTokenSource AfterCutTimeout(CancellationToken pass)
    {
        var shortWait = CancellationTokenSource.CreateLinkedTokenSource(pass);
        shortWait.CancelAfter(QueryStoreDailyCopyAfterCutTimeout);
        return shortWait;
    }

    /// <summary>The longest a reopen waits for the copy's own broken session to let go of the copy's advisory lock (#10953).</summary>
    private static readonly TimeSpan QueryStoreDailyCopyOldSessionLockWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// #10953: takes the copy's advisory lock on the session a reopen just opened. The copy's broken session may still hold it:
    /// Npgsql breaks the connection when the server's answer to the cancel request is slow, which is when the old backend has not yet
    /// stopped the statement and exited, and the lock goes only with that backend. The try-lock is tried again every 100 ms for up to
    /// <see cref="QueryStoreDailyCopyOldSessionLockWait"/>. The wait's deadline is checked between the probes and ends only the delay
    /// between them, never a probe under way: a statement the wait cancels while the server is slow to answer breaks the reopened
    /// connection again (Npgsql's Cancellation Timeout), and the caller would then reopen it a second time, wait another full wait and
    /// log a second Warning for one event (#10953). Each probe has the short timeout (<see cref="QueryStoreDailyCopyAfterCutTimeout"/>)
    /// linked to <paramref name="pass"/> instead, and a probe that reaches it logs the probe-failed Warning. Returns false after one
    /// Warning (none with a null <paramref name="logger"/>) when the lock was not had in the wait or the probe failed. A cancel of
    /// <paramref name="pass"/> propagates.
    /// </summary>
    private static async Task<bool> RetakeCopyLockAfterReopenAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken pass)
    {
        var clock = Stopwatch.StartNew();
        try
        {
            while (true)
            {
                using (var probeWait = AfterCutTimeout(pass))
                {
                    try
                    {
                        if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", probeWait.Token, QueryStoreDailyCopyLockKey) is true)
                        {
                            logger?.LogDebug("The Query Store corrected daily copy's new session holds the copy's lock again after {Milliseconds} ms (#10953).", clock.ElapsedMilliseconds);
                            return true;
                        }
                    }
                    catch (OperationCanceledException) when (probeWait.IsCancellationRequested && !pass.IsCancellationRequested)
                    {
                        logger?.LogWarning(
                            "The Query Store corrected daily copy could not take its lock on the reopened session within {Seconds:F0} s, so the writes after the cancel (the batch step-down and the failed-pass record) are lost this pass (#10953).",
                            QueryStoreDailyCopyAfterCutTimeout.TotalSeconds);
                        return false;
                    }
                }

                var remaining = QueryStoreDailyCopyOldSessionLockWait - clock.Elapsed;
                if (remaining <= TimeSpan.Zero)
                {
                    logger?.LogWarning(
                        "The Query Store corrected daily copy's broken session still held the copy's lock {Seconds:F0} s after its budget cancelled the statement under way, so the writes after the cancel (the batch step-down and the failed-pass record) are lost this pass (#10953).",
                        QueryStoreDailyCopyOldSessionLockWait.TotalSeconds);
                    return false;
                }

                await Task.Delay(remaining < TimeSpan.FromMilliseconds(100) ? remaining : TimeSpan.FromMilliseconds(100), pass);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "The Query Store corrected daily copy could not take its lock on the reopened session, so the writes after the cancel (the batch step-down and the failed-pass record) are lost this pass (#10953): {Message}",
                ex.Message);
            return false;
        }
    }

    /// <summary>
    /// #10953: after the copy's budget cancel, opens <paramref name="connection"/> again when it is no longer open, and takes the copy's
    /// advisory lock on the new session (<see cref="RetakeCopyLockAfterReopenAsync"/>), so the writes that follow the cancel (the
    /// step-down, the pass record, the deferral's marker write and the rest of the pass) run on a live session that holds the lock, as
    /// the pass did before the cancel. The old session's lock goes with that session, so the pass's own unlock balances the new one.
    /// Npgsql breaks the connection when the server's answer to the cancel request does not arrive within the connection's
    /// Cancellation Timeout. The caller's connection object is closed and opened again, not replaced, so the steps after the copy see an
    /// open connection. The reopen has the short timeout (<see cref="QueryStoreDailyCopyAfterCutTimeout"/>) linked to
    /// <paramref name="pass"/>. Returns true when the connection is open (and, after a reopen, holds the lock). A reopen that fails or
    /// reaches the timeout, or a lock that is not had, logs one Warning (none with a null <paramref name="logger"/>) and returns false,
    /// and the caller skips its writes. A cancel of <paramref name="pass"/> propagates.
    /// </summary>
    private static async Task<bool> ReopenAfterBudgetCutAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken pass)
    {
        if (connection.State == System.Data.ConnectionState.Open)
        {
            return true;
        }

        pass.ThrowIfCancellationRequested();
        using (var shortWait = AfterCutTimeout(pass))
        {
            try
            {
                if (!await ReopenBrokenConnectionAsync(
                    connection, logger, shortWait.Token,
                    "The Query Store corrected daily copy's connection broke when its budget cancelled the statement under way, and it could not be reopened, so the writes after the cancel (the batch step-down and the failed-pass record) are lost this pass (#10953): {Message}"))
                {
                    return false;
                }
            }
            catch (OperationCanceledException) when (shortWait.IsCancellationRequested && !pass.IsCancellationRequested)
            {
                logger?.LogWarning(
                    "The Query Store corrected daily copy's connection broke when its budget cancelled the statement under way, and it was not reopened within {Seconds:F0} s, so the writes after the cancel (the batch step-down and the failed-pass record) are lost this pass (#10953).",
                    QueryStoreDailyCopyAfterCutTimeout.TotalSeconds);
                return false;
            }
        }

        return await RetakeCopyLockAfterReopenAsync(connection, logger, pass);
    }

    /// <summary>Runs <paramref name="work"/> on the finish budget (or a short timeout): true when it finished, false when the budget cut it (the work is left
    /// for a later pass). A cancel of the pass propagates.</summary>
    private static async Task<bool> RunOnFinishBudgetAsync(Func<Task> work, CancellationTokenSource finish, CancellationToken pass)
    {
        try
        {
            await work();
            return true;
        }
        catch (OperationCanceledException) when (finish.IsCancellationRequested && !pass.IsCancellationRequested)
        {
            return false;
        }
    }

    /// <summary>ANALYZE of the materialization's chunks that overlap [<paramref name="from"/>, <paramref name="to"/>), oldest first, on
    /// <paramref name="finish"/>. Left is null when every one is analyzed, or the low edge of the first chunk the budget left (the range
    /// a later pass analyzes). CutIn names the chunk whose own ANALYZE the budget cut or whose lock wait ran out (55P03, a compression
    /// job holding it), null when the budget ran out between statements, and CutStart and CutEnd are that chunk's range. A cancel of
    /// <paramref name="pass"/> propagates.</summary>
    internal static async Task<(DateTime? Left, string? CutIn, DateTime? CutStart, DateTime? CutEnd)> AnalyzeQueryStoreDailyCopyRangeAsync(
        NpgsqlConnection connection, (string Schema, string Name) mat, DateTime from, DateTime to, CancellationToken finish, CancellationToken pass)
    {
        var chunks = new List<(string Name, DateTime Start, DateTime End)>();
        try
        {
            using (var list = new NpgsqlCommand(
                "SELECT format('%I.%I', c.chunk_schema, c.chunk_name), c.range_start, c.range_end FROM timescaledb_information.chunks AS c "
                + "WHERE c.hypertable_schema = $1 AND c.hypertable_name = $2 AND c.range_end > $3::timestamp AND c.range_start < $4::timestamp "
                + "ORDER BY c.range_start",
                connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                list.Parameters.AddWithValue(mat.Schema);
                list.Parameters.AddWithValue(mat.Name);
                list.Parameters.AddWithValue(from);
                list.Parameters.AddWithValue(to);
                await using var reader = await list.ExecuteReaderAsync(finish);
                while (await reader.ReadAsync(finish))
                {
                    chunks.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetDateTime(2)));
                }
            }

            foreach (var (name, start, end) in chunks)
            {
                if (finish.IsCancellationRequested)
                {
                    return (start > from ? start : from, null, null, null);
                }

                using var analyze = new NpgsqlCommand($"ANALYZE {name}", connection) { CommandTimeout = SetupTimeoutSeconds };
                try
                {
                    await analyze.ExecuteNonQueryAsync(finish);
                }
                catch (OperationCanceledException) when (!pass.IsCancellationRequested)
                {
                    return (start > from ? start : from, name, start, end);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable && !pass.IsCancellationRequested)
                {
                    /* The ANALYZE waited out its lock timeout behind a lock another job holds: the chunks before it are kept as analyzed,
                       as a budget cut keeps them. With the copy's own settings the finish budget normally fires first (it starts before
                       the chunk list, and the copy's lock timeout is no shorter than it and starts at the ANALYZE), so this is for a
                       lock_timeout shorter than the finish budget. */
                    return (start > from ? start : from, name, start, end);
                }
            }

            return (null, null, null, null);
        }
        catch (OperationCanceledException) when (!pass.IsCancellationRequested)
        {
            /* The chunk list itself was cut: the whole range stays pending. */
            return (from, null, null, null);
        }
    }

    /// <summary>ANALYZE of the materialization's chunks that hold a day this pass wrote (below F or above it), so the copied rows have
    /// statistics before any read plans over them, and no chunk the pass did not write is analyzed again.</summary>
    private static async Task AnalyzeQueryStoreDailyCopyChunksAsync(
        NpgsqlConnection connection, (string Schema, string Name) mat, List<DateTime> days, CancellationToken cancellationToken)
    {
        var chunks = new List<string>();
        using (var list = new NpgsqlCommand(
            "SELECT format('%I.%I', c.chunk_schema, c.chunk_name) FROM timescaledb_information.chunks AS c WHERE c.hypertable_schema = $1 AND c.hypertable_name = $2 "
            + "AND EXISTS (SELECT 1 FROM unnest($3::timestamp[]) AS d(day) WHERE d.day >= c.range_start AND d.day < c.range_end)",
            connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            list.Parameters.AddWithValue(mat.Schema);
            list.Parameters.AddWithValue(mat.Name);
            list.Parameters.AddWithValue(days.ToArray());
            await using var reader = await list.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                chunks.Add(reader.GetString(0));
            }
        }

        foreach (var chunk in chunks)
        {
            using var analyze = new NpgsqlCommand($"ANALYZE {chunk}", connection) { CommandTimeout = SetupTimeoutSeconds };
            await analyze.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    /// <summary>Counts a refused pass and resets the count on any other. From <see cref="QueryStoreDailyCopyAlertAfter"/> refused passes
    /// in a row it logs an error naming the cause: the freeze waits on the copy, so the write saving does not arrive until it runs. A pass
    /// of a whole copy (<paramref name="heal"/>, #10560) is its heal: the freeze does not wait on it, and its lines say so.</summary>
    private static async Task RecordQueryStoreDailyCopyPassAsync(
        NpgsqlConnection connection, ILogger? logger, QueryStoreDailyCopyOutcome outcome, string? cause, CancellationToken cancellationToken,
        bool heal = false)
    {
        try
        {
            if (outcome != QueryStoreDailyCopyOutcome.Refused)
            {
                using var clear = new NpgsqlCommand(DeleteQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                clear.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
                await clear.ExecuteNonQueryAsync(cancellationToken);
                return;
            }

            using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            read.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
            var failures = int.TryParse(await read.ExecuteScalarAsync(cancellationToken) as string, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) ? n + 1 : 1;
            await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyFailuresKey, failures.ToString(CultureInfo.InvariantCulture), cancellationToken);

            if (heal && failures >= QueryStoreDailyCopyAlertAfter)
            {
                logger?.LogError(
                    "The heal of the whole Query Store corrected daily copy (#10227) has failed {Failures} passes in a row: {Cause}. The copy stays whole, so the freeze does not wait on the heal. The days the heal writes stay as they are until it runs.",
                    failures, cause ?? "unknown");
            }
            else if (heal)
            {
                logger?.LogWarning("The heal of the whole Query Store corrected daily copy (#10227) could not run this pass: {Cause}", cause ?? "unknown");
            }
            else if (failures >= QueryStoreDailyCopyAlertAfter)
            {
                logger?.LogError(
                    "The Query Store corrected daily copy (#10227) has failed {Failures} passes in a row: {Cause}. The legacy Query Store hourly keeps refreshing until the copy runs.",
                    failures, cause ?? "unknown");
            }
            else
            {
                logger?.LogWarning("The Query Store corrected daily copy (#10227) could not run this pass: {Cause}", cause ?? "unknown");
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Warning, not Debug: a role without DML on collect.collector_state cannot count a refusal, so this line is the only word of it. */
            logger?.LogWarning(
                "Could not record the Query Store corrected daily copy's pass (#10227, outcome {Outcome}, cause {Cause}): {Message}",
                outcome, cause ?? "none", ex.Message);
        }
    }

    /// <summary>The count of failed copy passes in a row, or 0.</summary>
    public static async Task<int> ReadQueryStoreDailyCopyFailuresAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(ReadQueryStoreDailyCopyStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        read.Parameters.AddWithValue(QueryStoreDailyCopyFailuresKey);
        return int.TryParse(await read.ExecuteScalarAsync(cancellationToken) as string, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) ? n : 0;
    }

    /// <summary>Is a refresh policy attached to the legacy hourly? Throws when the catalog cannot be read.</summary>
    internal static async Task<bool?> ReadLegacyQueryStoreHourlyPolicyAttachedAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var jobs = new NpgsqlCommand(LegacyQueryStoreHourlyRefreshJobCountSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return Convert.ToInt64(await jobs.ExecuteScalarAsync(cancellationToken) ?? 0L, CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>
    /// Undoes the copy: deletes the corrected daily's rows below F and the marker, in one transaction. Refused once the legacy hourly's
    /// policy is detached (the legacy daily then lacks every day since the freeze, and a window below F would read it alone), and refused
    /// when the legacy daily no longer reaches the copied low edge (the copy would be the only copy of those days). Returns null when it
    /// ran, or the reason it refused.
    /// </summary>
    public static async Task<string?> UndoQueryStoreDailyCopyAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var marker = await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken);
        if (marker is null)
        {
            return "there is no Query Store corrected daily copy to undo";
        }

        if (await ReadLegacyQueryStoreHourlyPolicyAttachedAsync(connection, cancellationToken) != true)
        {
            return "the legacy Query Store hourly is frozen (its refresh policy is detached), so the legacy daily lacks every day since the freeze; "
                + "the copied days are the only daily the router can read below the floor, and the undo is refused";
        }

        var legacyFirst = await ScalarAsync(connection, $"SELECT min(bucket) FROM collect.{QueryStoreStatsDailyView}", cancellationToken) as DateTime?;
        if (legacyFirst is not DateTime first || first > marker.Low)
        {
            return "the legacy daily no longer reaches the lowest copied day, so the copied rows are the only copy of those days and the undo is refused";
        }

        if (await ResolveMaterializationAsync(connection, QueryStoreStatsCorrectedDailyView, cancellationToken) is not { } mat)
        {
            return "the corrected daily has no materialization hypertable";
        }

        if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
        {
            return "the Query Store corrected daily copy is running; try again after it finishes";
        }

        try
        {
            await using var tx = await connection.BeginTransactionAsync(cancellationToken);
            using (var delete = new NpgsqlCommand($"DELETE FROM \"{mat.Schema}\".\"{mat.Name}\" WHERE bucket < $1", connection, tx) { CommandTimeout = SetupTimeoutSeconds })
            {
                delete.Parameters.AddWithValue(marker.Floor);
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            using (var clear = new NpgsqlCommand(DeleteQueryStoreDailyCopyStateSql, connection, tx) { CommandTimeout = SetupTimeoutSeconds })
            {
                clear.Parameters.AddWithValue(QueryStoreDailyCopyKey);
                await clear.ExecuteNonQueryAsync(cancellationToken);
            }

            await tx.CommitAsync(cancellationToken);
            return null;
        }
        finally
        {
            await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
        }
    }
}
