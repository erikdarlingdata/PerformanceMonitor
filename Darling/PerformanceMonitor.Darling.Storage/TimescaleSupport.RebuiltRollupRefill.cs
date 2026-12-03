/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service's refill of a rollup the ensure sweep rebuilt WITH NO DATA while its raw table still held rows (#10320).
///
/// <para>The ensure sweep creates a missing rollup WITH NO DATA, and its refresh policy reaches only its own start offset back.
/// When the rollup was dropped (a reshape, a convergence rebuild, an operator drop) on a store whose raw table still holds rows,
/// every older day raw holds would stay empty in it and in every aggregate built on it until an operator ran
/// <c>--backfill-rollups</c>. The raw coverage gate keeps the raw purge held meanwhile, so the rows are there to rebuild from.</para>
///
/// <para><b>The marker.</b> The sweep writes one <c>collect.collector_state</c> row (server 0, <see cref="RebuiltRollupRefillOwner"/>,
/// the view as the key) for each rollup on <see cref="RollupBackfill.Targets"/> it creates while that rollup's raw table holds rows.
/// The row's value is the refill's slice width in the rollup's own buckets. The row is durable, so the refill resumes after a
/// restart at the width it had reached, and it needs no store object of its own. A store whose raw table holds no rows writes none:
/// its rollups will hold everything raw ever gets.</para>
///
/// <para><b>The refill.</b> <see cref="RefillRebuiltRollupsAsync"/> runs inside a housekeeping pass's own budget and works the marked
/// rollups in <see cref="RollupBackfill.Targets"/> order (by depth from raw), so an hourly is refilled before any daily on it: a marked
/// rollup waits while any rollup in its source chain is still marked. Each rollup is planned the way the operator verb plans it
/// (<see cref="RollupBackfill.Plan"/> on its probe, from its measured floor down to its source's oldest row), passes the verb's disk
/// preflight (<see cref="RollupBackfill.HasRoom"/>) before its first slice of the pass, and is refreshed by the verb's slice runner
/// (<see cref="RollupBackfill.RunSliceAsync"/>) newest first, at most <c>maxSlices</c> slices per pass across every rollup.</para>
///
/// <para><b>The slice width.</b> A slice is a whole number of the rollup's own buckets, from one bucket up to one
/// <see cref="RollupBackfill.SliceWidth"/>, starting at <see cref="RebuiltRollupRefillInitialWidthBuckets"/>. One raw hourly bucket can
/// cost seconds on a large store, so a day-wide slice (or one engine batch of about ten buckets) can outrun the pass's child budget,
/// and a slice cut before any of it commits leaves the floor where it was. So the width halves after a pass cut mid-slice with the
/// floor unmoved (down to one bucket), and doubles after a slice that took under a quarter of the budget (up to one day). A cut at one
/// bucket with the floor unmoved is a WARNING once per UTC day. Only a cut slice that ran a quarter of the budget itself counts, with
/// its 55P03 attempts and the waits after them taken out, so a rollup reached with seconds left, a retry after a policy refresh or a
/// shutdown keeps the width and says nothing. The slice runner's 55P03 wait is bounded by what is left of the
/// budget, so a collision with the rollup's own refresh policy defers the rollup to the next pass rather than spending the budget.</para>
///
/// <para><b>What a slice refreshes.</b> Every slice lies below the rollup's measured floor, so it holds no materialized bucket. A
/// plain refresh materializes only the part of its window the invalidation log still covers, so a slice runs plain only when the log
/// covers all of it, and forced otherwise. A refresh cut after the engine consumed part of a slice's entries therefore cannot leave a
/// hole the next pass skips: the next pass reads the log again and forces that slice.</para>
///
/// <para><b>Beside the operator verb.</b> The verb and the refill plan from the same measured floor, and TimescaleDB serializes
/// refreshes of one aggregate (55P03). Once the verb is done, the refill's next plan is complete and it deletes the marker.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>The <c>collect.collector_state</c> owner of the rebuilt-rollup refill markers (#10320), under server 0.</summary>
    internal const string RebuiltRollupRefillOwner = "rebuilt_rollup_refill";

    /// <summary>The most slices one housekeeping pass refreshes across every marked rollup (#10320). A slice is one to 24 hourly
    /// buckets (one bucket for a daily), so this is a runaway bound: the pass's own time budget is what normally ends it.</summary>
    public const int RebuiltRollupRefillSlicesPerPass = 48;

    /// <summary>The slice width, in the rollup's own buckets, a new marker starts at (#10320).</summary>
    public const int RebuiltRollupRefillInitialWidthBuckets = 6;

    /// <summary>How long the reads and the width write after a cut may take: the pass is already over its budget (#10320).</summary>
    private static readonly TimeSpan AfterCutTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Writes a rollup's refill marker: $1 the view, $2 the starting slice width.</summary>
    private const string MarkRebuiltRollupSql = $@"
INSERT INTO collect.collector_state AS s (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{RebuiltRollupRefillOwner}', $1, $2, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>Keeps a standing marker's slice width ($1 the view, $2 the width). Never writes a marker that is gone.</summary>
    private const string UpdateRebuiltRollupWidthSql = $@"
UPDATE collect.collector_state
SET state_value = $2, updated_at = now() AT TIME ZONE 'UTC'
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}' AND state_key = $1";

    /// <summary>Deletes a rollup's refill marker ($1 the view).</summary>
    private const string DeleteRebuiltRollupMarkerSql = $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}' AND state_key = $1";

    /// <summary>Every rollup that still has a refill marker, with its slice width.</summary>
    private const string RebuiltRollupMarkersSql = $@"
SELECT state_key, state_value
FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{RebuiltRollupRefillOwner}'";

    /// <summary>The backfill target for <paramref name="view"/>, or null when the view is not on <see cref="RollupBackfill.Targets"/>.</summary>
    internal static RollupBackfillTarget? RebuiltRollupRefillTargetFor(string view)
        => Array.Find(RollupBackfill.Targets, t => string.Equals(t.View, view, StringComparison.Ordinal));

    /// <summary>Writes the refill marker for <paramref name="view"/> at the starting width (#10320).</summary>
    internal static async Task MarkRebuiltRollupAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var mark = new NpgsqlCommand(MarkRebuiltRollupSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        mark.Parameters.AddWithValue(view);
        mark.Parameters.AddWithValue(RebuiltRollupRefillInitialWidthBuckets.ToString(CultureInfo.InvariantCulture));
        await mark.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The rollups that still have a refill marker (#10320), in no order.</summary>
    public static async Task<IReadOnlySet<string>> ReadRebuiltRollupMarkersAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        => new HashSet<string>((await ReadRebuiltRollupWidthsAsync(connection, cancellationToken)).Keys, StringComparer.Ordinal);

    /// <summary>Every standing refill marker and the slice width it holds, in the rollup's own buckets (#10320). A value that does
    /// not parse reads as the starting width.</summary>
    public static async Task<IReadOnlyDictionary<string, int>> ReadRebuiltRollupWidthsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var widths = new Dictionary<string, int>(StringComparer.Ordinal);
        using var read = new NpgsqlCommand(RebuiltRollupMarkersSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var text = reader.IsDBNull(1) ? null : reader.GetString(1);
            widths[reader.GetString(0)] = int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var width) && width > 0
                ? width
                : RebuiltRollupRefillInitialWidthBuckets;
        }

        return widths;
    }

    private static async Task WriteRebuiltRollupWidthAsync(NpgsqlConnection connection, string view, int width, CancellationToken cancellationToken)
    {
        using var update = new NpgsqlCommand(UpdateRebuiltRollupWidthSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        update.Parameters.AddWithValue(view);
        update.Parameters.AddWithValue(width.ToString(CultureInfo.InvariantCulture));
        await update.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task DeleteRebuiltRollupMarkerAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        using var delete = new NpgsqlCommand(DeleteRebuiltRollupMarkerSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        delete.Parameters.AddWithValue(view);
        await delete.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The note a read whose window reaches below <paramref name="floorUtc"/> carries while the rollup it routes to, or a rollup
    /// in that rollup's source chain, still has a refill marker (#10320). It replaces the pointer at <c>--backfill-rollups</c>: the
    /// service is already filling those hours back from raw.</summary>
    public static string RebuiltRollupRefillNote(DateTime floorUtc) =>
        "The rollup is being rebuilt from raw: the service refills it each hour from its floor, " +
        floorUtc.ToString("o", CultureInfo.InvariantCulture) +
        ", down to the oldest raw row, so points before that instant are missing, not zero, until the refill reaches them.";

    /// <summary>True when <paramref name="view"/> or any rollup in its source chain is in <paramref name="marked"/> (#10320).</summary>
    public static bool RebuiltRollupRefillPending(string view, IReadOnlySet<string> marked)
    {
        ArgumentNullException.ThrowIfNull(view);
        ArgumentNullException.ThrowIfNull(marked);

        if (marked.Contains(view))
        {
            return true;
        }

        var row = Array.FindIndex(RollupViews, r => string.Equals(r.View, view, StringComparison.Ordinal));
        return row >= 0 && SourceChainMarked(RollupViews[row].Source, marked as HashSet<string> ?? new HashSet<string>(marked, StringComparer.Ordinal));
    }

    /// <summary>The one reader of the refill markers for the reads that route to a rollup (#10320): true when
    /// <paramref name="view"/> or any rollup in its source chain still has a marker. A store without the markers' table, or a
    /// read of it that fails short of a cancellation, answers false, so the disclosure never fails the read it rides on.</summary>
    public static async Task<bool> RebuiltRollupRefillPendingAsync(NpgsqlDataSource postgres, string view, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            return RebuiltRollupRefillPending(view, await ReadRebuiltRollupMarkersAsync(connection, cancellationToken));
        }
        catch (NpgsqlException)
        {
            return false;
        }
    }

    /// <summary>True when a rollup in <paramref name="target"/>'s source chain still has a marker, so its refill waits.</summary>
    private static bool SourceChainMarked(RollupBackfillTarget target, HashSet<string> marked) => SourceChainMarked(target.Source, marked);

    /// <summary>True when <paramref name="source"/> or a rollup below it, walking source links down to raw, still has a marker.</summary>
    private static bool SourceChainMarked(string source, HashSet<string> marked)
    {
        for (var hop = 0; hop < RollupViews.Length; hop++)
        {
            var current = source;
            var parent = Array.FindIndex(RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
            if (parent < 0)
            {
                return false;
            }

            if (marked.Contains(current))
            {
                return true;
            }

            source = RollupViews[parent].Source;
        }

        return false;
    }

    /// <summary>The widest slice the refill takes for a rollup of <paramref name="bucketWidth"/>, in its buckets: one
    /// <see cref="RollupBackfill.SliceWidth"/> (24 for an hourly, 1 for a daily), never under one.</summary>
    public static int RebuiltRollupRefillMaxWidthBuckets(TimeSpan bucketWidth)
        => bucketWidth <= TimeSpan.Zero ? 1 : Math.Max(1, (int)(RollupBackfill.SliceWidth.Ticks / bucketWidth.Ticks));

    /// <summary>The width after a slice that finished in <paramref name="elapsed"/>: doubled (up to <paramref name="maxWidth"/>) when it
    /// took under a quarter of <paramref name="budget"/>, unchanged otherwise.</summary>
    public static int RebuiltRollupRefillWidthAfterSlice(int width, TimeSpan elapsed, TimeSpan budget, int maxWidth)
        => elapsed < budget / 4 ? Math.Min(maxWidth, width * 2) : width;

    /// <summary>The width after a pass was cut mid-slice with the floor unmoved: halved, never under one bucket.</summary>
    public static int RebuiltRollupRefillWidthAfterCut(int width) => Math.Max(1, width / 2);

    /// <summary>True when a slice cut after running <paramref name="ran"/> of its own (the time it spent in 55P03 attempts and the waits
    /// after them taken out) is the width's fault: it ran at least a quarter of <paramref name="budget"/>, the share under which a
    /// finished slice doubles the width. A shorter cut (a rollup reached with seconds left, a retry after a policy refresh, a
    /// shutdown) neither halves the width nor counts as a stall.</summary>
    public static bool RebuiltRollupRefillCutBlamesWidth(TimeSpan ran, TimeSpan budget) => ran >= budget / 4;

    /// <summary>The refill's probe of one rollup (#10320): the source's oldest row, the rollup's oldest and newest buckets and its
    /// materialized bytes. The verb's <see cref="RollupBackfill.ProbeSql"/> counts the rollup's distinct buckets, a scan that grows
    /// with every slice the refill adds. Here the bucket count is the span from the oldest to the newest bucket
    /// (<see cref="RebuiltRollupRefillBucketsSpanned"/>), read as two index lookups, so the probe a pass runs costs the same over a
    /// rollup the refill has filled as over an empty one. The span counts time buckets, the same unit as the buckets the plan adds.</summary>
    public static string RebuiltRollupRefillProbeSql(string view, string source, string sourceTimeColumn) => $@"
SELECT
    (SELECT min({sourceTimeColumn}) FROM collect.{source}) AS source_oldest,
    (SELECT min(bucket) FROM collect.{view}) AS coverage_oldest,
    (SELECT max(bucket) FROM collect.{view}) AS coverage_newest,
    (SELECT hypertable_size(format('%I.%I', c.materialization_hypertable_schema, c.materialization_hypertable_name)::regclass)
     FROM timescaledb_information.continuous_aggregates AS c
     WHERE c.view_schema = 'collect' AND c.view_name = '{view}') AS materialized_bytes";

    /// <summary>The buckets of <paramref name="width"/> from <paramref name="oldest"/> to <paramref name="newest"/>, both counted, or 0 when
    /// the rollup holds nothing.</summary>
    public static long RebuiltRollupRefillBucketsSpanned(DateTime? oldest, DateTime? newest, TimeSpan width)
        => oldest is DateTime from && newest is DateTime to && to >= from && width > TimeSpan.Zero ? ((to - from).Ticks / width.Ticks) + 1 : 0;

    /// <summary>Runs <see cref="RebuiltRollupRefillProbeSql"/> for <paramref name="target"/>.</summary>
    public static async Task<RollupBackfillProbe> RebuiltRollupRefillProbeAsync(
        NpgsqlConnection connection, RollupBackfillTarget target, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(target);

        using var command = new NpgsqlCommand(RebuiltRollupRefillProbeSql(target.View, target.Source, target.SourceTimeColumn), connection)
        {
            CommandTimeout = SetupTimeoutSeconds,
        };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new RollupBackfillProbe(null, null, 0, 0);
        }

        DateTime? At(int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetDateTime(ordinal);
        var oldest = At(1);
        return new RollupBackfillProbe(
            At(0), oldest, RebuiltRollupRefillBucketsSpanned(oldest, At(2), target.BucketWidth), reader.IsDBNull(3) ? 0 : reader.GetInt64(3));
    }

    /// <summary>
    /// The verb's disk preflight on the refill's plan (#10320): null when the store volume has room for
    /// <paramref name="estimatedBytes"/> (<see cref="RollupBackfill.HasRoom"/>), otherwise why not, with the shortfall.
    /// </summary>
    public static string? RebuiltRollupRefillDiskRefusal(long estimatedBytes, long freeBytes, string? freeError)
    {
        if (freeError is not null)
        {
            return "the free space on the store volume is unknown: " + freeError;
        }

        if (RollupBackfill.HasRoom(estimatedBytes, freeBytes))
        {
            return null;
        }

        var required = RollupBackfill.RequiredBytes(estimatedBytes);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"it needs {RollupBackfillPlan.FormatBytes(required)} free (an estimate of {RollupBackfillPlan.FormatBytes(estimatedBytes)} with {RollupBackfill.SafetyFactor:0.##}x headroom, plus the {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} reserve) and the store volume has {RollupBackfillPlan.FormatBytes(freeBytes)}, short by {RollupBackfillPlan.FormatBytes(required - freeBytes)}.");
    }

    /// <summary>
    /// True when the closed entries of <paramref name="invalidations"/> (see <see cref="RollupBackfill.ReadInvalidationLogAsync"/>)
    /// cover the whole half-open window, so a plain refresh of it materializes all of it.
    /// </summary>
    public static bool PendingOverWholeWindow(IReadOnlyList<(long Lowest, long Greatest)> invalidations, DateTime fromUtc, DateTime toUtc)
    {
        ArgumentNullException.ThrowIfNull(invalidations);

        var cursor = RollupBackfill.ToInternalMicroseconds(fromUtc);
        var last = RollupBackfill.ToInternalMicroseconds(toUtc) - 1;
        foreach (var (lowest, greatest) in invalidations.OrderBy(e => e.Lowest))
        {
            if (lowest > cursor)
            {
                return false;
            }

            if (greatest >= last)
            {
                return true;
            }

            cursor = Math.Max(cursor, greatest + 1);
        }

        return false;
    }

    /// <summary>
    /// Works the refill markers the ensure sweep wrote (#10320); see the type's remarks above. Refreshes at most
    /// <paramref name="maxSlices"/> slices in all. <paramref name="freeSpace"/> answers the disk preflight (the free bytes on the store
    /// volume, or why they are unknown). <paramref name="budget"/> is the caller's time budget for the pass: it sets the width rule and
    /// bounds the 55P03 wait, and the caller's <paramref name="cancellationToken"/> enforces it. <paramref name="warnings"/> keeps each
    /// kind of WARNING to once per UTC day per rollup (null warns every time). <paramref name="beforeSlice"/> and
    /// <paramref name="afterSlice"/> are called around each slice with the view and the slice's bounds. Failure-isolated per rollup: a
    /// throw other than cancellation logs, counts, and the next rollup goes on. Cancellation propagates, and the markers stay for the
    /// next pass.
    /// </summary>
    public static async Task<RebuiltRollupRefillSummary> RefillRebuiltRollupsAsync(
        NpgsqlConnection connection, ILogger? logger, int maxSlices,
        Func<CancellationToken, Task<(long FreeBytes, string? Error)>> freeSpace, TimeSpan budget, CancellationToken cancellationToken,
        RebuiltRollupRefillWarnings? warnings = null,
        Action<string, DateTime, DateTime>? afterSlice = null,
        Action<string, DateTime, DateTime>? beforeSlice = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(freeSpace);

        var passClock = Stopwatch.StartNew();
        var widths = new Dictionary<string, int>(await ReadRebuiltRollupWidthsAsync(connection, cancellationToken), StringComparer.Ordinal);
        var marked = new HashSet<string>(widths.Keys, StringComparer.Ordinal);
        if (marked.Count == 0)
        {
            return new RebuiltRollupRefillSummary(0, 0, 0, 0, 0);
        }

        var disclosure = new RefreshDisclosure(message => logger?.LogWarning("Rebuilt rollup refill: {Message}", message));
        var slicesRun = 0;
        /* What the standing markers already worked this pass still have to write: a later rollup's preflight counts it too. */
        var pendingBytes = 0L;
        var completed = 0;
        var deferred = 0;
        var failures = 0;

        /* Each kind of WARNING once per UTC day per rollup, the repeats at Debug. */
        LogLevel Daily(string view, string kind) => warnings is null || warnings.ShouldWarn(view, kind) ? LogLevel.Warning : LogLevel.Debug;

        /* A marker whose view is no longer a backfill target (frozen since, or retired) has nothing to refill. */
        foreach (var stale in marked.Where(v => RebuiltRollupRefillTargetFor(v) is null).ToArray())
        {
            await DeleteRebuiltRollupMarkerAsync(connection, stale, cancellationToken);
            marked.Remove(stale);
        }

        foreach (var target in RollupBackfill.Targets)
        {
            if (!marked.Contains(target.View))
            {
                continue;
            }

            if (SourceChainMarked(target, marked) || slicesRun >= maxSlices)
            {
                deferred++;
                continue;
            }

            var startWidth = 0;
            var width = 0;
            var estimate = 0L;
            try
            {
                var probe = await RebuiltRollupRefillProbeAsync(connection, target, cancellationToken);
                var rawBytes = await RollupBackfill.RawBytesAsync(connection, target.RawTable, cancellationToken);
                var plan = RollupBackfill.Plan(
                    target.View, probe.SourceOldestUtc, probe.CoverageOldestUtc, probe.MaterializedBuckets, probe.MaterializedBytes, rawBytes, target.BucketWidth);
                if (plan.Refusal is not null)
                {
                    failures++;
                    logger?.Log(
                        Daily(target.View, "refused"),
                        "Rebuilt rollup refill: {View} is not refilled, its plan is refused: {Refusal} The marker stays until --backfill-rollups or a later pass can refill it.",
                        target.View, plan.Refusal);
                    continue;
                }

                if (!plan.IsComplete)
                {
                    estimate = plan.EstimatedBytes;
                    var (freeBytes, freeError) = await freeSpace(cancellationToken);
                    if (freeError is not null)
                    {
                        /* The verb's own free-space read is the only source the store has, so with it unanswered no pass can clear the
                           preflight: the refill is off here until the operator runs the verb with the figure. */
                        deferred++;
                        logger?.Log(
                            Daily(target.View, "disk-unknown"),
                            "Rebuilt rollup refill: {View} is not refilled on this store: the free space on the store volume cannot be read ({Error}), so the disk preflight cannot pass and the automatic refill is off here. The marker stays. Run --backfill-rollups with --free-space to refill it.",
                            target.View, freeError);
                        continue;
                    }

                    if (RebuiltRollupRefillDiskRefusal(plan.EstimatedBytes + pendingBytes, freeBytes, freeError) is string noRoom)
                    {
                        deferred++;
                        var earlier = pendingBytes > 0
                            ? " The estimate includes " + RollupBackfillPlan.FormatBytes(pendingBytes) + " the rollups before it in this pass still have to write."
                            : "";
                        logger?.Log(
                            Daily(target.View, "disk"),
                            "Rebuilt rollup refill: {View} is not refilled this pass, {Refusal}{Earlier} The marker stays. Make room, or run --backfill-rollups (with --free-space when the store is on another host).",
                            target.View, noRoom, earlier);
                        continue;
                    }

                    var maxWidth = RebuiltRollupRefillMaxWidthBuckets(target.BucketWidth);
                    startWidth = widths[target.View];
                    width = Math.Clamp(startWidth, 1, maxWidth);
                    var floorAtStart = probe.CoverageOldestUtc;
                    var invalidations = await RollupBackfill.ReadInvalidationLogAsync(connection, target.View, cancellationToken);
                    var ranAll = true;
                    for (var end = plan.ToUtc; end > plan.FromUtc;)
                    {
                        if (slicesRun >= maxSlices)
                        {
                            ranAll = false;
                            break;
                        }

                        /* A budget already spent between slices is not a slice the width can be blamed for. */
                        cancellationToken.ThrowIfCancellationRequested();

                        /* The next slice starts at the bucket of the source's newest row below it: a stretch the source holds no row in has
                           nothing to materialize, and walking it slice by slice would spend every pass's slice cap on it. A newest row below
                           the plan's start reached the source after the plan was made: the plan's range holds no row below this slice, and
                           a slice stepped down to that row would open on the plan's start after its own end (TimescaleDB's 22023). */
                        if (await NewestSourceBelowAsync(connection, target, end, cancellationToken) is not DateTime below || below < plan.FromUtc)
                        {
                            break;
                        }

                        var top = AlignDown(below, target.BucketWidth) + target.BucketWidth;
                        if (top < end)
                        {
                            if (end - top >= RollupBackfill.SliceWidth * RebuiltRollupRefillSlicesPerPass)
                            {
                                logger?.Log(
                                    Daily(target.View, "gap"),
                                    "Rebuilt rollup refill: {View}'s source holds no row from {Top} to {End}; the refill steps over that stretch.",
                                    target.View, top, end);
                            }

                            end = top;
                        }

                        var start = end - TimeSpan.FromTicks(target.BucketWidth.Ticks * width);
                        if (start < plan.FromUtc)
                        {
                            start = plan.FromUtc;
                        }

                        var force = !PendingOverWholeWindow(invalidations, start, end);
                        beforeSlice?.Invoke(target.View, start, end);
                        var waited = TimeSpan.Zero;
                        var sliceClock = Stopwatch.StartNew();
                        try
                        {
                            await RollupBackfill.RunSliceAsync(
                                connection, target.View, start, end, disclosure, cancellationToken, force: force,
                                budgetLeft: () => budget - passClock.Elapsed, concurrentWait: w => waited += w);
                        }
                        catch (OperationCanceledException)
                        {
                            /* Only the slice's own run is held against the width: the 55P03 attempts and the waits after them are not. */
                            var blamed = RebuiltRollupRefillCutBlamesWidth(sliceClock.Elapsed - waited, budget);
                            await AfterCutMidSliceAsync(connection, logger, target.View, floorAtStart, width, blamed, Daily);
                            throw;
                        }

                        slicesRun++;
                        afterSlice?.Invoke(target.View, start, end);
                        width = RebuiltRollupRefillWidthAfterSlice(width, sliceClock.Elapsed, budget, maxWidth);
                        end = start;
                    }

                    if (width != startWidth)
                    {
                        await WriteRebuiltRollupWidthAsync(connection, target.View, width, cancellationToken);
                    }

                    if (!ranAll)
                    {
                        deferred++;
                        continue;
                    }

                    var floor = await RollupBackfill.ReadCoverageFloorAsync(connection, target.View, cancellationToken);
                    var sourceOldest = await RollupBackfill.OldestInstantAsync(connection, target.Source, target.SourceTimeColumn, cancellationToken);
                    if (sourceOldest is DateTime oldest && (floor is not DateTime reached || reached > oldest))
                    {
                        /* Every slice of the plan ran and the floor still stops short: the slice runner has done what it does, and the
                           forced whole-range repair is the operator verb's. Said once and the marker cleared, so no pass repeats it. */
                        logger?.LogWarning(
                            "Rebuilt rollup refill: {View} stops at {Floor} after every slice down to its source's oldest row ({Oldest}); --backfill-rollups repairs the rest.",
                            target.View, floor, oldest);
                    }
                }

                await DeleteRebuiltRollupMarkerAsync(connection, target.View, cancellationToken);
                marked.Remove(target.View);
                completed++;
                logger?.LogInformation("Rebuilt rollup refill: {View} holds its source's history again.", target.View);
            }
            catch (PostgresException ex) when (ex.SqlState == RollupBackfill.ConcurrentRefreshSqlState)
            {
                /* The rollup's own refresh policy holds it and the budget left cannot wait it out: not now, next pass, at the width
                   this pass learned. */
                deferred++;
                if (width > 0 && width != startWidth)
                {
                    await KeepWidthAfterCutAsync(connection, logger, target.View, width);
                }

                logger?.LogInformation(
                    "Rebuilt rollup refill: {View} is being refreshed by its policy; it resumes next pass from the measured floor.", target.View);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures++;
                logger?.LogWarning(
                    "Rebuilt rollup refill of {View} failed; the marker stays and a later pass resumes it from the measured floor: {Message}",
                    target.View, ex.Message);
            }
            finally
            {
                if (marked.Contains(target.View))
                {
                    pendingBytes += estimate;
                }
            }
        }

        return new RebuiltRollupRefillSummary(slicesRun, completed, deferred, failures, marked.Count);
    }

    /// <summary>A pass cut mid-slice. A cut the width is not blamed for (<see cref="RebuiltRollupRefillCutBlamesWidth"/>), or one
    /// after the floor moved since the rollup's work in this pass began, keeps the width this pass learned. Otherwise the next pass
    /// takes half the width, and a cut at one bucket says so once per UTC day. Runs on the cut pass's connection under its own short
    /// timeout, not the cut token, and never hides the cut: a failure here is logged and the caller rethrows the cancellation.</summary>
    private static async Task AfterCutMidSliceAsync(
        NpgsqlConnection connection, ILogger? logger, string view, DateTime? floorAtStart, int width, bool blamed,
        Func<string, string, LogLevel> daily)
    {
        try
        {
            using var shortWait = new CancellationTokenSource(AfterCutTimeout);
            if (!blamed)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
                return;
            }

            var floor = await RollupBackfill.ReadCoverageFloorAsync(connection, view, shortWait.Token);
            if (floor != floorAtStart)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
                return;
            }

            if (width > 1)
            {
                await WriteRebuiltRollupWidthAsync(connection, view, RebuiltRollupRefillWidthAfterCut(width), shortWait.Token);
                return;
            }

            logger?.Log(
                daily(view, "stalled"),
                "Rebuilt rollup refill: {View} made no progress this pass, its one-bucket slice below {Floor} did not finish inside the budget. The marker stays, and --backfill-rollups refills it without the pass's budget.",
                view, floor);
        }
        catch (Exception ex)
        {
            /* The short timeout's own cancellation lands here too: the caller rethrows the pass's cut either way. */
            logger?.LogDebug("Rebuilt rollup refill: the width of {View} was not kept after a cut: {Message}", view, ex.Message);
        }
    }

    /// <summary>The newest instant <paramref name="target"/>'s source holds below <paramref name="end"/>, or null when it holds none: one
    /// index lookup.</summary>
    private static async Task<DateTime?> NewestSourceBelowAsync(
        NpgsqlConnection connection, RollupBackfillTarget target, DateTime end, CancellationToken cancellationToken)
    {
        using var read = new NpgsqlCommand(
            $"SELECT max({target.SourceTimeColumn}) FROM collect.{target.Source} WHERE {target.SourceTimeColumn} < $1", connection)
        {
            CommandTimeout = SetupTimeoutSeconds,
        };
        read.Parameters.AddWithValue(end);
        return await read.ExecuteScalarAsync(cancellationToken) is DateTime newest ? newest : null;
    }

    /// <summary>Keeps the width a pass learned for a rollup it defers on a 55P03, under the short after-cut timeout. A failure is
    /// logged at Debug: the width is a heuristic, and the next pass starts from the stored one.</summary>
    private static async Task KeepWidthAfterCutAsync(NpgsqlConnection connection, ILogger? logger, string view, int width)
    {
        try
        {
            using var shortWait = new CancellationTokenSource(AfterCutTimeout);
            await WriteRebuiltRollupWidthAsync(connection, view, width, shortWait.Token);
        }
        catch (Exception ex)
        {
            logger?.LogDebug("Rebuilt rollup refill: the width of {View} was not kept after a deferral: {Message}", view, ex.Message);
        }
    }
}

/// <summary>Keeps each kind of rebuilt-rollup refill WARNING (#10320) to once per UTC day per rollup. One instance per service
/// process: a restart may say it once more.</summary>
public sealed class RebuiltRollupRefillWarnings
{
    private readonly Dictionary<(string View, string Kind), DateTime> _warnedOn = new();
    private readonly Func<DateTime> _utcNow;

    public RebuiltRollupRefillWarnings(Func<DateTime>? utcNow = null) => _utcNow = utcNow ?? (() => DateTime.UtcNow);

    /// <summary>True the first time <paramref name="kind"/> is asked for <paramref name="view"/> on a UTC day.</summary>
    public bool ShouldWarn(string view, string kind)
    {
        var today = _utcNow().Date;
        lock (_warnedOn)
        {
            if (_warnedOn.TryGetValue((view, kind), out var day) && day == today)
            {
                return false;
            }

            _warnedOn[(view, kind)] = today;
            return true;
        }
    }
}

/// <summary>One pass of the rebuilt-rollup refill (#10320): slices refreshed, rollups finished (marker deleted), rollups left for a
/// later pass (a source still marked, the pass's slice cap reached, no room on the store volume, or a policy refresh in the way),
/// isolated failures, and markers still standing.</summary>
public readonly record struct RebuiltRollupRefillSummary(int SlicesRun, int Completed, int Deferred, int Failures, int MarkersLeft);
