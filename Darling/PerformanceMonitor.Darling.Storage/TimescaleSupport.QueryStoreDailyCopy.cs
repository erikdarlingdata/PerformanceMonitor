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

/// <summary>What the copy needs to grow a batch back (#12938): the time since the pass step's budget started, and that budget.
/// <see cref="Start"/> is the size the pass began with, which a cut of a larger batch goes back to.</summary>
public sealed class QueryStoreDailyCopyGrowth(Func<TimeSpan> elapsed, TimeSpan budget)
{
    public TimeSpan Elapsed => elapsed();

    public TimeSpan Budget => budget;

    internal (int BatchDays, int Slices)? Start { get; set; }

    /// <summary>The size to go back to when the cut batch of <paramref name="failedDays"/> days was larger than the pass began with, else null.</summary>
    internal (int BatchDays, int Slices)? StartIfLarger(int failedDays, QueryStoreDailyCopyMarker stored)
        => Start is { } start && failedDays > 0 && (failedDays > start.BatchDays || (start.BatchDays == 1 && stored.Slices < start.Slices)) ? start : null;

    /// <summary>Whether a batch expected to take <paramref name="expected"/> fits twice over in what is left of the budget.</summary>
    internal bool Fits(TimeSpan expected) => expected * 2 <= Budget - Elapsed;
}

/// <summary>The corrected daily copy's marker (#10227), one <c>collect.collector_state</c> row. <paramref name="Floor"/>
/// is F, <paramref name="Low"/> the lowest day copied. <paramref name="BatchDays"/> and <paramref name="Slices"/>
/// (#10560) size the batch. <paramref name="SliceDay"/>, <paramref name="SliceNext"/> and
/// <paramref name="SliceMaterialization"/> are the slice cursor, restarted for a new materialization.
/// <paramref name="BoundaryRewrite"/>, <paramref name="BoundaryDigest"/>, <paramref name="BoundaryMaterialization"/>,
/// <paramref name="NewBoundaryRewrite"/>, <paramref name="NewBoundaryDigest"/> and
/// <paramref name="NewBoundaryMaterialization"/> are up to two owed rewrites (#10637), dropped unrun on a digest match.
/// <paramref name="HealedMaterialization"/>, <paramref name="HealedFloor"/> and <paramref name="HealedDay"/> are the
/// last heal check. <paramref name="AnalyzeFrom"/>, <paramref name="AnalyzeCut"/> and
/// <paramref name="AnalyzeCutMaterialization"/> track unanalyzed chunks. <paramref name="LongDay"/> and
/// <paramref name="LongDayFailures"/> (#10580, #10649) are the long-batch step's, counted apart since the hourly pass
/// clears the pass failure count. No <paramref name="BoundaryRewritten"/> means the boundary day is owed a rewrite
/// (#10581).</summary>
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

/// <summary>Where the heal's check for corrected-only days stands (#12895): the two materializations and the first day it started from,
/// the next day to check, and the days found below it.</summary>
internal sealed record QueryStoreDailyCopyCheckProgress(
    string Materialization, string LegacyMaterialization, DateTime First, DateTime Next, IReadOnlyList<DateTime> Kept)
{
    private const string Format = "yyyy-MM-dd";

    internal string Serialize() => string.Create(CultureInfo.InvariantCulture,
        $"mat={Materialization};legacy_mat={LegacyMaterialization};first={First:yyyy-MM-dd};next={Next:yyyy-MM-dd};kept={string.Join(',', Kept.Select(d => d.ToString(Format, CultureInfo.InvariantCulture)))}");

    /// <summary>Null for no row or one that cannot be read whole, so the check starts over.</summary>
    internal static QueryStoreDailyCopyCheckProgress? Parse(string? value)
    {
        var parts = (value ?? string.Empty).Split(';').Select(p => p.Split('=', 2)).Where(p => p.Length == 2)
            .ToDictionary(p => p[0], p => p[1], StringComparer.Ordinal);
        if (!parts.TryGetValue("mat", out var mat) || !parts.TryGetValue("legacy_mat", out var legacy)
            || !TryDay(parts.GetValueOrDefault("first"), out var first) || !TryDay(parts.GetValueOrDefault("next"), out var next)
            || !parts.TryGetValue("kept", out var list))
        {
            return null;
        }

        var kept = new List<DateTime>();
        foreach (var text in list.Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            if (!TryDay(text, out var day))
            {
                return null;
            }

            kept.Add(day);
        }

        return new QueryStoreDailyCopyCheckProgress(mat, legacy, first, next, kept);
    }

    private static bool TryDay(string? text, out DateTime day)
        => DateTime.TryParseExact(text, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out day);
}

/// <summary>
/// The Query Store corrected daily copy (#10227): copies legacy daily days below F (the corrected daily's first whole
/// day) into the corrected daily, newest first, so the router reads it alone and the legacy hourly can freeze.
/// <para>Each batch commits with the marker's low edge, so the daily stays contiguous. While the legacy daily exists,
/// days missing from a rebuilt corrected daily are copied again.</para>
/// <para>An over-budget 1-day batch splits into server_id ranges (the compression segmentby) (#10560). A session
/// advisory lock (<see cref="QueryStoreDailyCopyLockKey"/>), also taken by <see cref="RollupBackfill.RunSliceAsync"/>,
/// spans every batch and the marker write. An uncuttable day or slice counts no failed pass (#10580, #10649).</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the copy's rows, under server 0.</summary>
    public const string QueryStoreDailyCopyOwner = "store_maintenance";

    /// <summary>The state key of the copy's marker.</summary>
    public const string QueryStoreDailyCopyKey = "qs_corrected_daily_copy";

    /// <summary>The state key of the copy's count of failed passes in a row.</summary>
    public const string QueryStoreDailyCopyFailuresKey = "qs_corrected_daily_copy_failures";

    /// <summary>The state key of the progress of the heal's check for corrected-only days (#12895).</summary>
    public const string QueryStoreDailyCopyCheckKey = "qs_corrected_daily_copy_check";

    /// <summary>The session advisory lock key the copy and the slice runner share.</summary>
    public const long QueryStoreDailyCopyLockKey = 1022710227L;

    /// <summary>Days per batch.</summary>
    public const int QueryStoreDailyCopyBatchDays = 30;

    /// <summary>The most slices a 1-day batch is cut into (#10560). A slice that still outruns the budget at this count cannot be cut
    /// smaller, so the hourly pass leaves it to the long-batch step (#10649) and counts no failure, whatever number of servers its
    /// range holds.</summary>
    public const int QueryStoreDailyCopyMaxSlices = 64;

    /// <summary>
    /// The server id ranges of one day, at most <paramref name="slices"/> of them (#10560). The end ranges are open (null),
    /// so they cover every server id, and they are the same on every pass because days below F do not change.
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
    /// When it runs out the ANALYZE stops at the chunk under way, so the steps after it still run, and the chunks of [AnalyzeFrom, F) not
    /// analyzed yet stay pending in the marker. A chunk whose own ANALYZE is cut on two passes in a row is skipped (autovacuum has its
    /// statistics). Chunks a heal wrote outside that range are left to autovacuum.</summary>
    public static readonly TimeSpan QueryStoreDailyCopyFinishBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The budget of the long-batch step (#10580): one batch that cannot be cut smaller (#10649), outside the hourly pass,
    /// whose later steps keep their reserve (#10609, #10610). Each statement still has its own 300 s command timeout.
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
    /// The floor every refresh of the corrected daily is clamped to, or null when no copy has started: the marker's F.
    /// <para>A frozen store whose raw holds rows below F lowers it, since nothing else can heal those days (#10343).</para>
    /// <para>Source retention raises it, else a refresh replaces a whole day with partial sums (#10626).</para>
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
    /// <paramref name="floor"/> raised past the newest source chunk retention can drop within
    /// <see cref="RetentionEligibleMargin"/>, only when the aggregate holds rows in the window (#10692, #10720, #10830).
    /// <para>Retention takes no copy lock, and a refresh over a dropped chunk deletes the aggregate's rows.</para>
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

    /// <summary>The legacy daily's days in [<c>$1</c>, <c>$2</c>) that the materialization <paramref name="materialization"/> lacks
    /// (<paramref name="onlyMissing"/>), or every one of them, newest first, at most <c>$3</c>, each with the count of all of them.
    /// A series of days with one <c>LIMIT 1</c> probe a day on each side: the limit keeps the planner from joining the days to the
    /// whole corrected daily (#12962), and the range pair, not an equality, keeps a missing day from scanning an uncompressed chunk (#5521).</summary>
    internal static string QueryStoreDailyCopyDaysSql(string materialization, bool onlyMissing) => $@"
SELECT g.day, (count(*) OVER ())::integer
FROM generate_series(date_trunc('day', $1::timestamp), $2::timestamp, interval '1 day') AS g(day)
CROSS JOIN LATERAL (SELECT 1 AS hit FROM collect.{QueryStoreStatsDailyView} AS l WHERE l.bucket >= g.day AND l.bucket <= g.day LIMIT 1) AS l
{(onlyMissing ? $"LEFT JOIN LATERAL (SELECT 1 AS hit FROM {materialization} AS m WHERE m.bucket >= g.day AND m.bucket <= g.day LIMIT 1) AS m ON true" : string.Empty)}
WHERE g.day >= $1::timestamp AND g.day < $2::timestamp
{(onlyMissing ? "AND m.hit IS NULL" : string.Empty)}
ORDER BY g.day DESC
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
    /// The copy as the Periodic pass runs it. With too little of <paramref name="passLeft"/> over
    /// <paramref name="reserve"/> it returns <see cref="QueryStoreDailyCopyOutcome.NotDue"/>.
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
        return await RunQueryStoreDailyCopyStepAsync(connection, logger, utcNow, copyBudget, QueryStoreDailyCopyBatchCap, passToken, budget: budget);
    }

    /// <summary>
    /// The copy as a Periodic pass step on <paramref name="copyBudget"/>. A budget cancel counts a failed pass, shrinks the batch
    /// under way (#10560) and answers <see cref="QueryStoreDailyCopyOutcome.Copying"/> so later steps run. A batch grows back after a
    /// quick commit (#12938). A cut of a batch larger than the pass began with goes back to that size and counts no failed pass. <paramref name="budget"/> is what
    /// <paramref name="copyBudget"/> was given, and <paramref name="elapsed"/> is a test seam.
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> RunQueryStoreDailyCopyStepAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationTokenSource copyBudget, TimeSpan batchCap,
        CancellationToken passToken, Action<int>? afterBatch = null, Action<int>? beforeCommit = null, TimeSpan? budget = null,
        Func<TimeSpan>? elapsed = null)
    {
        ArgumentNullException.ThrowIfNull(copyBudget);
        var clock = Stopwatch.StartNew();
        elapsed ??= () => clock.Elapsed;
        var growth = new QueryStoreDailyCopyGrowth(elapsed, budget ?? QueryStoreDailyCopyBudget);
        var underWay = new StrongBox<int>(0);
        try
        {
            return await CopyLegacyQueryStoreDailyAsync(
                connection, logger, utcNow, copyBudget.Token, capSpent: () => elapsed() >= batchCap, afterBatch: afterBatch, passToken: passToken,
                beforeCommit: beforeCommit, batchUnderWay: underWay, growth: growth);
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
                var (next, whole, grownCut) = await StepDownQueryStoreDailyCopyBatchAsync(connection, logger, failedDays, growth, passToken);
                var what = failedDays > 0 ? "and the batch under way rolled back" : "with no batch under way, so no batch rolled back";
                /* #12938: a batch larger than the pass began with was a try after committed batches, so its cut is no failed pass. */
                if (grownCut)
                {
                    logger?.LogInformation(
                        "The Query Store corrected daily copy (#12938) rolled back a batch it had made larger in this pass; the next batch takes {Next}. No failed pass is counted.",
                        next ?? "the same size");
                }

                await RecordQueryStoreDailyCopyPassAsync(
                    connection, logger, grownCut ? QueryStoreDailyCopyOutcome.Copying : QueryStoreDailyCopyOutcome.Refused,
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
    /// Runs the marker's long day outside the hourly retention pass (#10580). A held lock uses no attempt, nor does a copied
    /// batch (#10649). A failed run waits for the next UTC day.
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

    /// <summary>Counts one failed long-batch run and returns the count (#10580). Written outside any transaction, only while
    /// the marker still owes <paramref name="day"/>. A failed write is logged and ignored.
    /// <paramref name="current"/> null reads the marker here.</summary>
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
    /// The next smaller batch: halve to 1 day, then double the slices (#10560). A new slice count restarts the day at
    /// slice 0, since slices of different counts differ. At the most slices the cursor stays (#10649). A cut with no batch
    /// under way leaves the size as it is, and a cut of a batch larger than the pass began with goes back to that size (#12938).
    /// Returns a null description when nothing could be written.
    /// </summary>
    private static async Task<(string? Next, bool Whole, bool GrownCut)> StepDownQueryStoreDailyCopyBatchAsync(
        NpgsqlConnection connection, ILogger? logger, int failedDays, QueryStoreDailyCopyGrowth growth, CancellationToken cancellationToken)
    {
        var whole = false;
        try
        {
            whole = (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken))?.IsDone == true;

            /* #10953: after a reopen the session already holds the copy's lock (ReopenAfterBudgetCutAsync took it), and a session
               advisory lock stacks, so this try-lock succeeds and its unlock below balances it. */
            if (await ScalarAsync(connection, "SELECT pg_try_advisory_lock($1)", cancellationToken, QueryStoreDailyCopyLockKey) is not true)
            {
                return (null, whole, false);
            }

            try
            {
                if (await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken) is not { } marker)
                {
                    return (null, whole, false);
                }

                /* #10560, #12938: no batch was under way (the heal's cut, a day list, a count or the server id read outran the budget, or
                   the cut fell between batches). A smaller batch cannot make any of those shorter, so the marker stays as it is. */
                if (failedDays == 0)
                {
                    return (DescribeQueryStoreDailyCopyBatch(marker), marker.IsDone, false);
                }

                /* #12938: a short last batch is halved from the size the pass began with when this pass had made the size larger. */
                var start = growth.StartIfLarger(failedDays, marker);
                var tried = Math.Min(marker.BatchDays, growth.Start?.BatchDays ?? marker.BatchDays);
                var smaller = start is { } began
                    ? marker with { BatchDays = began.BatchDays, Slices = began.Slices, SliceNext = 0 }
                    : marker.BatchDays > 1 && failedDays != 1
                    ? marker with { BatchDays = Math.Max(1, tried / 2) }
                    : marker.Slices >= QueryStoreDailyCopyMaxSlices
                        ? marker with { BatchDays = 1 }
                        : marker with { BatchDays = 1, Slices = Math.Min(QueryStoreDailyCopyMaxSlices, marker.Slices * 2), SliceNext = 0 };
                await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyKey, smaller.Serialize(), cancellationToken);
                return (DescribeQueryStoreDailyCopyBatch(smaller), smaller.IsDone, start is not null);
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

            return (null, whole, false);
        }
    }

    /// <summary>
    /// One pass of the copy. Never throws but for cancellation. Work after the batches runs on
    /// <paramref name="finishBudget"/>, so its cancel is not read as a batch that outran the budget.
    /// <paramref name="batchUnderWay"/> holds the open batch's day count. <paramref name="longBatch"/> copies only the long
    /// day (#10580). <paramref name="lockTimeout"/> is a test seam (#10711).
    /// </summary>
    public static async Task<QueryStoreDailyCopyOutcome> CopyLegacyQueryStoreDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken,
        int maxBatches = QueryStoreDailyCopyBatchesPerPass, Func<bool>? capSpent = null, Action<int>? afterBatch = null,
        CancellationToken? passToken = null, TimeSpan? finishBudget = null, Action<int>? beforeCommit = null, StrongBox<int>? batchUnderWay = null,
        bool longBatch = false, string? lockTimeout = null, QueryStoreDailyCopyGrowth? growth = null)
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
            var outcome = await CopyUnderLockAsync(connection, logger, utcNow, marker, maxBatches, capSpent, afterBatch, beforeCommit, batchUnderWay, finish, finishSpan, cancellationToken, pass, longBatch, growth);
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

    /// <summary>Records the pass on the finish budget. A pass that moved the copy on still records after that budget is
    /// spent, so its outcome clears the failure count. A cancel of the pass propagates.</summary>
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
    /// The oldest bucket in <paramref name="mat"/>, or null. A plain min(bucket) plans and locks every chunk, so this reads
    /// below the oldest chunk's upper edge, and falls back to the full read when that chunk is empty.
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
        TimeSpan finishSpan, CancellationToken cancellationToken, CancellationToken pass, bool longBatch = false,
        QueryStoreDailyCopyGrowth? growth = null)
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
            /* #12895: a pass stopped in the check cuts and heals nothing, since a missing day copied with no cut after it would be deleted
               by a later cut. It is not a failed pass. */
            var (correctedOnly, checkedAll) = await CheckQueryStoreDailyCopyCorrectedOnlyDaysAsync(
                connection, logger, materialization, identity, healFirst, healUpper, currentFloor?.Date ?? healFirst, capSpent, cancellationToken, pass);
            if (!checkedAll)
            {
                return (QueryStoreDailyCopyOutcome.Copying, null, true);
            }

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

            /* #12895: the check's saved answers stay for the next pass. A cut only takes rows from those days, and a heal writes the
               legacy daily's keys, so neither adds a key the legacy daily lacks. */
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
        else if (marker.IsDone)
        {
            /* #12895: no day is missing, so no cut is coming that a kept answer would serve. */
            await DeleteQueryStoreDailyCopyCheckAsync(connection, null, cancellationToken);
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
        var daysMoved = 0;
        int? daysLeft = null;
        var stoppedAtCap = false;
        DateTime? wholeDay = null;
        var longestSlice = TimeSpan.Zero;
        if (growth is not null)
        {
            growth.Start = (marker.BatchDays, marker.Slices);
        }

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
                stoppedAtCap = true;
                break;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var batchStarted = growth?.Elapsed ?? TimeSpan.Zero;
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
                (days, daysLeft) = await CopyDaysAndTotalAsync(
                    connection, materialization, legacyFirst ?? marker.Floor, upper, onlyMissing: !firstCopy, marker.BatchDays, cancellationToken);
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
                       compared as row text so a NULL module name matches and the join still hashes. The legacy side names the day
                       too, so that hash reads one day and not the whole legacy daily (#12962). The first copy's day D keeps the
                       whole-day delete, and so does every other heal batch: its days hold no row, so there is nothing to keep. */
                    var keepsCorrectedOnly = !firstCopy && days.Count == 1;
                    var deleteSql = keepsCorrectedOnly
                        ? $"DELETE FROM {materialization} AS m WHERE m.bucket = ANY($1){ofSlice} AND EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} AS l "
                            + "WHERE l.bucket = ANY($1) AND l.bucket = m.bucket AND ROW(l.server_id, l.server_name, l.database_name, l.module_name, l.query_hash)::text "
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
                daysMoved += days.Count;
                daysLeft -= days.Count;
            }

            /* #12938: a batch made smaller grows back, unless a long day is owed. A boundary day's rewrite does not count. Slices go down
               after a day this pass copied whole, judged by its longest slice, since the servers' rows are uneven. Days double once the day
               is no longer sliced. The larger batch has to fit twice over in what is left of the budget. */
            if (growth is not null && !longBatch && !rewriteDay && marker.LongDay is null && !isLongDay)
            {
                var took = growth.Elapsed - batchStarted;
                var slices = marker.Slices;
                var batchDays = marker.BatchDays;
                if (sliced)
                {
                    if (slice == 0)
                    {
                        wholeDay = days[0];
                        longestSlice = TimeSpan.Zero;
                    }

                    longestSlice = took > longestSlice ? took : longestSlice;
                    if (lastSlice && wholeDay == days[0] && growth.Fits(longestSlice * 2))
                    {
                        slices /= 2;
                    }
                }
                else if (batchDays < QueryStoreDailyCopyBatchDays)
                {
                    var larger = Math.Min(QueryStoreDailyCopyBatchDays, batchDays * 2);
                    if (growth.Fits(took * larger / days.Count))
                    {
                        batchDays = larger;
                    }
                }

                if ((slices != marker.Slices || batchDays != marker.BatchDays)
                    && await ReadQueryStoreDailyCopyMarkerAsync(connection, cancellationToken) is { } stored)
                {
                    /* Under the copy's lock, and only the size changes in the stored marker: the low edge and the heal stamp stay. */
                    await WriteQueryStoreDailyCopyStateAsync(
                        connection, null, QueryStoreDailyCopyKey, (stored with { BatchDays = batchDays, Slices = slices }).Serialize(), cancellationToken);
                    marker = marker with { BatchDays = batchDays, Slices = slices };
                }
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

        /* #12938: a pass that stops at its batches or its cap with days left says so. The count is the last day list's, less what was
           copied since. A pass that only went on with a day from an earlier pass read no list. */
        if (!longBatch && !complete && commits > 0 && (stoppedAtCap || batches >= maxBatches)
            && (daysLeft > 0 || marker.SliceDay is not null))
        {
            logger?.LogInformation(
                "The Query Store corrected daily copy (#12938) moved {Moved} days{Part} this pass and stops at its limit with {Left} days left: the next pass takes {Next} per batch.",
                daysMoved, marker.SliceDay is null ? "" : " and a part of one more", daysLeft?.ToString(CultureInfo.InvariantCulture) ?? "an uncounted number of",
                DescribeQueryStoreDailyCopyBatch(marker));
        }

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
    /// whole day). On a store already frozen the marker was lost: F is no lower than the day the corrected daily's source starts, and the
    /// copy starts done, so only days the materialization lacks are copied. With no source to read that day from, the copy refuses (the
    /// cause names it). No marker and no refusal when the corrected daily is empty.</summary>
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
    /// key is the corrected daily's group-by columns, compared as row text so it is NULL-safe and hashable (#10692). The day is a literal
    /// on both sides, so each plans the chunk that holds it alone and the anti join can hash (#12895).</summary>
    private static async Task<bool> QueryStoreDailyCopyDayHoldsKeyTheLegacyDailyLacksAsync(
        NpgsqlConnection connection, string materialization, DateTime day, CancellationToken cancellationToken)
    {
        var at = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return await ScalarAsync(connection,
            $"SELECT EXISTS (SELECT 1 FROM {materialization} AS m WHERE m.bucket = '{at}'::timestamp AND NOT EXISTS (SELECT 1 FROM collect.{QueryStoreStatsDailyView} AS l "
            + $"WHERE l.bucket = '{at}'::timestamp AND ROW(l.server_id, l.server_name, l.database_name, l.module_name, l.query_hash)::text "
            + "= ROW(m.server_id, m.server_name, m.database_name, m.module_name, m.query_hash)::text))",
            cancellationToken) is true;
    }

    /// <summary>The start of the earliest pending corrected daily invalidation overlapping [from, below), or null (#10637).
    /// The start is not raised to <paramref name="from"/>: that could land above the older boundary day. Both logs are read,
    /// since entries move from the hypertable log to the materialization log only on refresh.</summary>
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

    /// <summary>The days in [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) where the corrected daily's
    /// <paramref name="materialization"/> holds a key the legacy daily lacks, oldest first (#10560), added to
    /// <paramref name="found"/>. One statement a calendar day (#12895). <paramref name="stopBeforeNext"/> is asked between days and ends
    /// the walk when true. <paramref name="dayChecked"/> runs after each day.</summary>
    internal static async Task<List<DateTime>> QueryStoreDailyCopyCorrectedOnlyDaysAsync(
        NpgsqlConnection connection, string materialization, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken,
        List<DateTime>? found = null, Func<DateTime, Task>? dayChecked = null, Func<bool>? stopBeforeNext = null)
    {
        var days = found ?? [];
        for (var day = fromUtc.Date; day < toUtc; day = day.AddDays(1))
        {
            if (day > fromUtc.Date && stopBeforeNext?.Invoke() == true)
            {
                break;
            }

            if (await QueryStoreDailyCopyDayHoldsKeyTheLegacyDailyLacksAsync(connection, materialization, day, cancellationToken))
            {
                days.Add(day);
            }

            if (dayChecked is not null)
            {
                await dayChecked(day);
            }
        }

        return days;
    }

    /// <summary>
    /// The heal's check for corrected-only days over [<paramref name="healFirst"/>, <paramref name="healUpper"/>), resumed across passes
    /// (#12895). <c>Complete</c> is false when <paramref name="capSpent"/>, or the budget after a saved day, stopped it. Only days below
    /// <paramref name="keepBelow"/> are saved: the source and raw hold nothing of them, so no refresh can add a key there.</summary>
    private static async Task<(List<DateTime> Days, bool Complete)> CheckQueryStoreDailyCopyCorrectedOnlyDaysAsync(
        NpgsqlConnection connection, ILogger? logger, string materialization, string identity, DateTime healFirst, DateTime healUpper,
        DateTime keepBelow, Func<bool>? capSpent, CancellationToken cancellationToken, CancellationToken pass)
    {
        var legacy = await ReadMaterializationFromCatalogAsync(connection, QueryStoreStatsDailyView, cancellationToken) is { } legacyMat
            ? MaterializationIdentity(legacyMat)
            : QueryStoreStatsDailyView;
        var saved = QueryStoreDailyCopyCheckProgress.Parse(
            await ScalarAsync(connection, ReadQueryStoreDailyCopyStateSql, cancellationToken, QueryStoreDailyCopyCheckKey) as string);

        var from = healFirst;
        List<DateTime> found = [];
        if (saved is not null && saved.Materialization == identity && saved.LegacyMaterialization == legacy && saved.First <= healFirst)
        {
            var next = saved.Next < keepBelow ? saved.Next : keepBelow;
            from = next > healFirst ? next : healFirst;
            found = saved.Kept.Where(d => d >= healFirst && d < from).ToList();
            if (saved.Next > keepBelow)
            {
                /* The days from the floor up can gain a key while it stands lower, so they are checked again once it has risen past them. */
                await WriteQueryStoreDailyCopyStateAsync(
                    connection, null, QueryStoreDailyCopyCheckKey, (saved with { Next = from, Kept = found }).Serialize(), cancellationToken);
            }
        }

        var savedDays = 0;
        var stopped = false;
        var reached = from;
        try
        {
            await QueryStoreDailyCopyCorrectedOnlyDaysAsync(
                connection, materialization, from, healUpper, cancellationToken, found,
                async day =>
                {
                    var next = day.AddDays(1);
                    if (next > keepBelow)
                    {
                        return;
                    }

                    var progress = new QueryStoreDailyCopyCheckProgress(identity, legacy, healFirst, next, found);
                    await WriteQueryStoreDailyCopyStateAsync(connection, null, QueryStoreDailyCopyCheckKey, progress.Serialize(), cancellationToken);
                    reached = next;
                    savedDays++;
                },
                () => stopped = capSpent?.Invoke() == true);
        }
        catch (OperationCanceledException) when (savedDays > 0 && cancellationToken.IsCancellationRequested && !pass.IsCancellationRequested)
        {
            /* The saved days are the next pass's start, so this pass moved on. With no connection and lock for the pass record,
               the cancel goes on to the step, which handles a failed reopen (#10953). */
            if (!await ReopenAfterBudgetCutAsync(connection, logger, pass))
            {
                throw;
            }

            stopped = true;
        }

        if (stopped)
        {
            logger?.LogInformation(
                "The Query Store corrected daily copy's check for corrected-only days (#12895) stopped at {Day:yyyy-MM-dd}, short of {Upper:yyyy-MM-dd}, with {Found} days to keep so far: the next pass goes on from there.",
                reached, healUpper, found.Count);
        }

        return (found, !stopped);
    }

    /// <summary>Drops the saved progress of the heal's check when a refresh from <paramref name="fromUtc"/> reaches a day it has
    /// passed, since that refresh can add a key there (#12895). The caller holds the copy's lock.</summary>
    internal static async Task ForgetQueryStoreDailyCopyCheckFromAsync(NpgsqlConnection connection, DateTime fromUtc, CancellationToken cancellationToken)
    {
        var saved = QueryStoreDailyCopyCheckProgress.Parse(
            await ScalarAsync(connection, ReadQueryStoreDailyCopyStateSql, cancellationToken, QueryStoreDailyCopyCheckKey) as string);
        if (saved is not null && saved.Next > fromUtc.Date)
        {
            await DeleteQueryStoreDailyCopyCheckAsync(connection, null, cancellationToken);
        }
    }

    private static async Task DeleteQueryStoreDailyCopyCheckAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        using var clear = new NpgsqlCommand(DeleteQueryStoreDailyCopyStateSql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds };
        clear.Parameters.AddWithValue(QueryStoreDailyCopyCheckKey);
        await clear.ExecuteNonQueryAsync(cancellationToken);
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
        => (await CopyDaysAndTotalAsync(connection, materialization, fromUtc, toUtc, onlyMissing, batchDays, cancellationToken)).Days;

    /// <summary>The next <paramref name="batchDays"/> days to copy, and how many there are in all.</summary>
    private static async Task<(List<DateTime> Days, int Total)> CopyDaysAndTotalAsync(
        NpgsqlConnection connection, string materialization, DateTime fromUtc, DateTime toUtc, bool onlyMissing, int batchDays, CancellationToken cancellationToken)
    {
        var days = new List<DateTime>();
        var total = 0;
        if (fromUtc >= toUtc)
        {
            return (days, total);
        }

        using var command = new NpgsqlCommand(QueryStoreDailyCopyDaysSql(materialization, onlyMissing), connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(fromUtc);
        command.Parameters.AddWithValue(toUtc);
        command.Parameters.AddWithValue(batchDays);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
            total = reader.GetInt32(1);
        }

        return (days, total);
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
    /// Retakes the copy's lock on a reopened session, retrying while the broken backend still holds it (#10953). The
    /// deadline ends only the delays: cancelling a probe on a slow server breaks the connection again.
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
    /// After a budget cancel, reopens a connection Npgsql broke and retakes the copy's lock (#10953). False means the caller
    /// skips its writes.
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

    /// <summary>ANALYZE of the chunks overlapping [<paramref name="from"/>, <paramref name="to"/>), oldest first. Left is the
    /// low edge of the first chunk not done, else null. CutIn names a chunk cut by the budget or a lock wait (55P03), with
    /// its range in CutStart and CutEnd.</summary>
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
    /// Undoes the copy: deletes the corrected daily's rows below F and the marker. Refused when the legacy daily cannot
    /// replace those days. Returns null when it ran, or the refusal reason.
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

            await DeleteQueryStoreDailyCopyCheckAsync(connection, tx, cancellationToken);
            await tx.CommitAsync(cancellationToken);
            return null;
        }
        finally
        {
            await ScalarAsync(connection, "SELECT pg_advisory_unlock($1)", CancellationToken.None, QueryStoreDailyCopyLockKey);
        }
    }
}
